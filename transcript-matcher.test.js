const { test, describe } = require('node:test');
const assert = require('node:assert');

// ============= Core Matching Functions =============

// Check if two words are "similar enough" using heuristics
// Handles typos, US/UK spelling, minor transcription errors
function wordsAreSimilar(word1, word2) {
  if (word1 === word2) return true;

  const len1 = word1.length;
  const len2 = word2.length;

  // Very short words must match exactly or differ by 1
  if (len1 <= 2 || len2 <= 2) {
    return levenshtein(word1, word2) <= 1;
  }

  // Check if they share the same start (common for spelling variants)
  const minLen = Math.min(len1, len2);
  const prefixLen = Math.min(3, minLen - 1);
  const samePrefix = word1.substring(0, prefixLen) === word2.substring(0, prefixLen);

  // Allow edit distance proportional to word length
  // ~20% of length, minimum 1, maximum 3
  const maxDist = Math.min(3, Math.max(1, Math.floor(Math.max(len1, len2) * 0.25)));
  const dist = levenshtein(word1, word2);

  // Similar if: same prefix and small edit distance, OR very small edit distance
  return (samePrefix && dist <= maxDist) || dist <= Math.ceil(maxDist / 2);
}

function levenshtein(a, b) {
  const matrix = [];
  for (let i = 0; i <= b.length; i++) {
    matrix[i] = [i];
  }
  for (let j = 0; j <= a.length; j++) {
    matrix[0][j] = j;
  }
  for (let i = 1; i <= b.length; i++) {
    for (let j = 1; j <= a.length; j++) {
      if (b.charAt(i - 1) === a.charAt(j - 1)) {
        matrix[i][j] = matrix[i - 1][j - 1];
      } else {
        matrix[i][j] = Math.min(
          matrix[i - 1][j - 1] + 1,
          matrix[i][j - 1] + 1,
          matrix[i - 1][j] + 1
        );
      }
    }
  }
  return matrix[b.length][a.length];
}

function findBestPartialMatch(sentence, sentenceIdx, actualText, allSentences) {
  if (!actualText) return null;
  const words = sentence.split(/\s+/);
  if (words.length === 0) return null;

  const actWords = actualText.split(/\s+/);
  const numSentences = allSentences.length;

  // Calculate the proportional region for this sentence
  const wordsPerSentence = actWords.length / numSentences;
  const expectedCenter = (sentenceIdx + 0.5) * wordsPerSentence;
  const baseRadius = Math.max(wordsPerSentence * 2, words.length + 10);

  let bestMatch = null;
  let bestScore = 0;

  // Define search region
  const searchStart = Math.max(0, Math.floor(expectedCenter - baseRadius));
  const searchEnd = Math.min(actWords.length, Math.ceil(expectedCenter + baseRadius));

  // Pre-compute lowercase sentence and word set
  const sentenceLower = sentence.toLowerCase();
  const sentenceWordsArr = sentenceLower.split(/\s+/);
  const sentenceWordSet = new Set(sentenceWordsArr);

  // Try the most likely window size first (same as sentence), then nearby sizes
  const windowSizes = [words.length, words.length + 1, words.length - 1, words.length + 2, words.length - 2, words.length + 3];

  for (const windowSize of windowSizes) {
    if (windowSize < 1) continue;

    for (let i = searchStart; i <= searchEnd - windowSize; i++) {
      const windowWords = actWords.slice(i, i + windowSize);

      // Quick check: require at least one word to be similar to expected
      const firstWord = windowWords[0].toLowerCase();
      const lastWord = windowWords[windowWords.length - 1].toLowerCase();
      const firstSimilar = sentenceWordsArr.some(sw => wordsAreSimilar(sw, firstWord));
      const lastSimilar = sentenceWordsArr.some(sw => wordsAreSimilar(sw, lastWord));
      if (!firstSimilar && !lastSimilar) {
        continue;
      }

      const window = windowWords.join(' ');
      const dist = levenshtein(sentenceLower, window.toLowerCase());
      const score = 1 - (dist / Math.max(sentence.length, window.length));

      // Mild position preference
      const centerDist = Math.abs(i + windowWords.length / 2 - expectedCenter);
      const positionBonus = 1 - (centerDist / actWords.length) * 0.1;
      const adjustedScore = score * positionBonus;

      if (adjustedScore > bestScore && score > 0.5) {
        bestScore = adjustedScore;
        bestMatch = {
          text: window,
          start: i,
          end: i + windowWords.length,
          editDistance: dist,
          similarity: score
        };
      }
    }

    // Early exit if we found a very good match
    if (bestScore > 0.9) break;
  }

  // If no match in region, try full text with higher threshold
  if (!bestMatch) {
    for (const windowSize of windowSizes) {
      if (windowSize < 1) continue;

      for (let i = 0; i <= actWords.length - windowSize; i++) {
        const windowWords = actWords.slice(i, i + windowSize);
        const window = windowWords.join(' ');
        const dist = levenshtein(sentenceLower, window.toLowerCase());
        const score = 1 - (dist / Math.max(sentence.length, window.length));

        if (score > bestScore && score > 0.7) {
          bestScore = score;
          bestMatch = {
            text: window,
            start: i,
            end: i + windowWords.length,
            editDistance: dist,
            similarity: score
          };
        }
      }

      if (bestScore > 0.9) break;
    }
  }

  // Post-process: trim leading/trailing words that clearly belong to OTHER sentences
  if (bestMatch) {
    // Build set of words from other sentences
    const otherSentenceWords = new Set();
    for (let i = 0; i < allSentences.length; i++) {
      if (i === sentenceIdx) continue;
      for (const w of allSentences[i].toLowerCase().split(/\s+/)) {
        otherSentenceWords.add(w);
      }
    }

    // Check if word is close to expected sentence (using heuristic similarity)
    const isCloseToExpected = (word) => {
      const w = word.toLowerCase();
      return sentenceWordsArr.some(sw => wordsAreSimilar(sw, w));
    };

    // Check if word clearly belongs to another sentence (exact match only)
    const belongsToOther = (word) => otherSentenceWords.has(word.toLowerCase());

    let matchWords = bestMatch.text.split(/\s+/);

    // Only trim if word belongs to another sentence AND is not close to expected
    while (matchWords.length > 0 && belongsToOther(matchWords[0]) && !isCloseToExpected(matchWords[0])) {
      matchWords.shift();
      bestMatch.start++;
    }

    while (matchWords.length > 0 && belongsToOther(matchWords[matchWords.length - 1]) && !isCloseToExpected(matchWords[matchWords.length - 1])) {
      matchWords.pop();
      bestMatch.end--;
    }

    if (matchWords.length === 0) {
      return null;
    }

    // Recalculate similarity after trimming
    bestMatch.text = matchWords.join(' ');
    bestMatch.editDistance = levenshtein(sentence.toLowerCase(), bestMatch.text.toLowerCase());
    bestMatch.similarity = 1 - (bestMatch.editDistance / Math.max(sentence.length, bestMatch.text.length));

    if (bestMatch.similarity < 0.5) {
      return null;
    }
  }

  // Reject if another sentence is a clearly better match
  if (bestMatch) {
    const matchedText = bestMatch.text.toLowerCase();
    const ourSimilarity = bestMatch.similarity;

    for (let i = 0; i < allSentences.length; i++) {
      if (i === sentenceIdx) continue;
      const otherSentence = allSentences[i].toLowerCase();
      const otherDist = levenshtein(otherSentence, matchedText);
      const otherSimilarity = 1 - (otherDist / Math.max(otherSentence.length, matchedText.length));

      if (otherSimilarity > ourSimilarity + 0.05) {
        return null;
      }
    }
  }

  return bestMatch;
}

function analyzeTranscripts(expectedSentences, actualText) {
  const results = {
    exactMatches: [],
    partialMatches: [],
    noMatches: [],
    stats: {
      total: expectedSentences.length,
      exact: 0,
      partial: 0,
      missing: 0,
      missingStart: 0,
      missingEnd: 0,
      wordSubstitution: 0,
      extraWords: 0
    }
  };

  expectedSentences.forEach((sentence, idx) => {
    // Check for exact match
    if (actualText.includes(sentence)) {
      results.exactMatches.push({ idx, sentence });
      results.stats.exact++;
      return;
    }

    // Try partial match
    const partial = findBestPartialMatch(sentence, idx, actualText, expectedSentences);
    if (partial) {
      const expectedWords = sentence.toLowerCase().split(/\s+/);
      const actualWords = partial.text.toLowerCase().split(/\s+/);

      // Detect type of divergence
      let divergenceType = 'other';

      // Check if actual is a suffix of expected (missing start)
      const actualJoined = actualWords.join(' ');
      const expectedJoined = expectedWords.join(' ');
      if (expectedJoined.endsWith(actualJoined) && actualWords.length < expectedWords.length) {
        divergenceType = 'missingStart';
        results.stats.missingStart++;
      }
      // Check if actual is a prefix of expected (missing end)
      else if (expectedJoined.startsWith(actualJoined) && actualWords.length < expectedWords.length) {
        divergenceType = 'missingEnd';
        results.stats.missingEnd++;
      }
      // Check if same length but different words (substitution)
      else if (actualWords.length === expectedWords.length) {
        divergenceType = 'wordSubstitution';
        results.stats.wordSubstitution++;
      }
      // Check if actual has more words (extra words inserted)
      else if (actualWords.length > expectedWords.length) {
        divergenceType = 'extraWords';
        results.stats.extraWords++;
      }

      results.partialMatches.push({
        idx,
        sentence,
        actual: partial.text,
        similarity: partial.similarity,
        editDistance: partial.editDistance,
        divergenceType
      });
      results.stats.partial++;
    } else {
      results.noMatches.push({ idx, sentence });
      results.stats.missing++;
    }
  });

  return results;
}

// ============= Test Data =============

const expectedText = `a tusk is used to make costly gifts a big wet stain was on the round carpet a blue crane is a tall wading bird a bowl of rice is free with chicken stew a break in the dam almost caused a flood a brown leather bag hung from its strap a castle built from sand fails to endure a child s wit saved the day for us a chink in the wall allowed a draft to blow a clean neck means a neat collar a cloud of dust stung his tender eyes a cold dip restores health and zest a cone costs 5 cents on mondays a cramp is no small danger on a swim a cruise in warm waters in a sleek yacht is fun a cup of sugar makes sweet fudge a dash of pepper spoils beef stew a fence cuts through the corner lot a filing case is now hard to buy a flat pack takes less luggage space a force equal to that would move the earth a fresh start will work such wonders a fur muff is stylish once more a gem in the rough needs work to polish a gold ring will please most any girl a gold vase is both rare and costly a good book informs of what we ought to know a gray mare walked before the colt a joy to every child is the swan boat a king ruled the state in the early days a lame back kept his score low a large size in stockings is hard to sell a lathe cuts and trims any wood a list of names is carved around the base a man in a blue sweater sat at the desk a pencil with black lead writes best a pink shell was found on the sandy beach a plea for funds seems to come again a pod is what peas always grow in a pot of tea helps to pass the evening a pound of sugar costs more than eggs a quart of milk is water for the most part a rag will soak up spilled water a rich farm is rare in this sandy waste a ridge on a smooth surface is a bump or flaw a ripe plum is fit for a king s palate a rod is used to catch pink salmon a round hole was drilled through the thin board a round mat will cover the dull spot a salt pickle tastes fine with ham a sash of gold silk will trim her dress a saw is a tool used for making boards a severe storm tore down the barn a shower of dirt fell from the hot pipes a siege will crack the strong defense a sip of tea revives his tired friend a 6 comes up more often than a 10 a small creek cut across the field a smatter of french is worse than none a speedy man can beat this track mark a steep trail is painful for our feet a stiff cord will do to fasten your shoe a streak of color ran down the left edge a strong bid may scare your partner stiff a stuffed chair slipped from the moving van a sullen smile gets few friends a tame squirrel makes a nice pet a thick coat of black paint covered all a thin book fits in the side pocket a thin stripe runs down the middle a thing of small note can cause despair a toad and a frog are hard to tell apart a vent near the edge brought in fresh air a waxed floor makes us lose balance a whiff of it will cure the most stubborn cold a white silk jacket goes with any shoes a wisp of cloud hung in the blue air a yacht slid around the point into the bay a young child should not suffer fright a zestful food is the hot cross bun acid burns holes in wool cloth act on these orders with great speed add salt before you fry the egg add the column and put the sum here add the store s account to the last cent add the sum to the product of these 3 adding fast leads to wrong sums after the dance they went straight home all sat frozen and watched the screen always close the barn door tight an abrupt start does not win the prize at night the alarm roused him from a deep sleep at that high level the air is pure bad nerves are jangled by a door slam bail the boat to stop it from sinking bathe and relax in the cool green grass be sure to set that lamp firmly in the hole beat the dust from the rug onto the lawn beef is scarcer than some lamb better hash is made of rare beef`;

const actualText = `a tusk is used to make costly gift a big wet stain was on the round carpet a blue crane is a tall wading bird a bowl of rice is free with the chicken stew a clean neck means a neat collar a cloud of dust stung his tender eyes a cold dip restores health and zest the cone costs 5 cents on monday a cramp is no small danger on a swim a cruise in warm waters in a sleek yacht is fun a cup of sugar makes sweet fudge a dash of pepper spoils beef stew a fresh start will work such wonders a firm muff is stylish once more a gem in the rough needs work to polish a gold ring will please most any girl the gold vase is both rare and costly the good book informs of what we ought to know a grey mare walked before the colt a joy to every child is the swan boat a king ruled the state in the early days a lame back kept his score low large size in stockings is hard to sell a lathe cuts and trims any wood a man in a blue sweater sat at the desk a pencil with black lead writes best pink shell was found on the sandy beach plea for funds seems to come again a pod is what peas always grow in a pot of tea helps to pass the evening a pound of sugar costs more than eggs a quart of milk is water for the most part a rag will soak up spilled water a rich farm is rare in this sandy waste the ridge on a smooth surface is a bump or floor a ripe plum is fit for a king s palette a rod is used to catch pink salmon a round hole was drilled through the thin board a round mat will cover the dull spot a salt pickle tastes fine with ham address a saw is a tool used for making boards a severe storm tore down the old barn a shower of dirt fell from the hot pipes a siege will cross the sip of tea revives his tired friend a 6 comes up more often than a 10 a small creek cut across the field a smatter of french is worse than none a speedy man can beat this track mark a steep trail is painful for our feet a stiff cord will do to fasten your shoe a streak of colour round down the left s edge a strong bid may scare your partner stiff a stuffed chair slipped from the moving van a sullen smile gets few friends a tame squirrel makes a nice pet a thick coat of black paint covered all a thin book fits in the side pocket a thin stripe runs down the middle a thing of small note can cause despair a toad and a frog are hard to tell apart a whiff of it will cure the most stubborn cold a white silk jacket goes with any shoes a wisp of cloud hung in the blue air a yacht slid around the point into the bay a young child should not suffer fright a zestful food is the hot cross bum acid burns holes in wool cloth act on these orders with great speed add the column and put the sum here add the store s account to the last cent add the sum to the product of these 3 adding fast leads to wrong sums after the dance they went straight home or sat frozen and watched the screen always close the barn door tight an abrupt start does not win the prize at night the alarm roused him from a deep slee at that high level the air is pure bad nerves are jangled by a door slam bail the boat to stop it from sinking relax in the cool green grass be sure to set the lamp firmly in the hole beat the dust from the rug onto the lawn scarcer than some lamb better hash mm hmm mm hmm mm hmm mm hmm mm hmm mm hmm mm hmm mm hmm mm hmm mm hmm mm hmm mm hmm mm hmm mm hmm mm hmm mm hmm mm hmm mm hmm mm hmm`;

// Split expected text into sentences (we know they're separated by known patterns)
// For this test, we'll use a list of known sentences
const expectedSentences = [
  "a tusk is used to make costly gifts",
  "a big wet stain was on the round carpet",
  "a blue crane is a tall wading bird",
  "a bowl of rice is free with chicken stew",
  "a break in the dam almost caused a flood",
  "a brown leather bag hung from its strap",
  "a castle built from sand fails to endure",
  "a child s wit saved the day for us",
  "a chink in the wall allowed a draft to blow",
  "a clean neck means a neat collar",
  "a cloud of dust stung his tender eyes",
  "a cold dip restores health and zest",
  "a cone costs 5 cents on mondays",
  "a cramp is no small danger on a swim",
  "a cruise in warm waters in a sleek yacht is fun",
  "a cup of sugar makes sweet fudge",
  "a dash of pepper spoils beef stew",
  "a fence cuts through the corner lot",
  "a filing case is now hard to buy",
  "a flat pack takes less luggage space",
  "a force equal to that would move the earth",
  "a fresh start will work such wonders",
  "a fur muff is stylish once more",
  "a gem in the rough needs work to polish",
  "a gold ring will please most any girl",
  "a gold vase is both rare and costly",
  "a good book informs of what we ought to know",
  "a gray mare walked before the colt",
  "a joy to every child is the swan boat",
  "a king ruled the state in the early days",
  "a lame back kept his score low",
  "a large size in stockings is hard to sell",
  "a lathe cuts and trims any wood",
  "a list of names is carved around the base",
  "a man in a blue sweater sat at the desk",
  "a pencil with black lead writes best",
  "a pink shell was found on the sandy beach",
  "a plea for funds seems to come again",
  "a pod is what peas always grow in",
  "a pot of tea helps to pass the evening",
  "a pound of sugar costs more than eggs",
  "a quart of milk is water for the most part",
  "a rag will soak up spilled water",
  "a rich farm is rare in this sandy waste",
  "a ridge on a smooth surface is a bump or flaw",
  "a ripe plum is fit for a king s palate",
  "a rod is used to catch pink salmon",
  "a round hole was drilled through the thin board",
  "a round mat will cover the dull spot",
  "a salt pickle tastes fine with ham",
  "a sash of gold silk will trim her dress",
  "a saw is a tool used for making boards",
  "a severe storm tore down the barn",
  "a shower of dirt fell from the hot pipes",
  "a siege will crack the strong defense",
  "a sip of tea revives his tired friend",
  "a 6 comes up more often than a 10",
  "a small creek cut across the field",
  "a smatter of french is worse than none",
  "a speedy man can beat this track mark",
  "a steep trail is painful for our feet",
  "a stiff cord will do to fasten your shoe",
  "a streak of color ran down the left edge",
  "a strong bid may scare your partner stiff",
  "a stuffed chair slipped from the moving van",
  "a sullen smile gets few friends",
  "a tame squirrel makes a nice pet",
  "a thick coat of black paint covered all",
  "a thin book fits in the side pocket",
  "a thin stripe runs down the middle",
  "a thing of small note can cause despair",
  "a toad and a frog are hard to tell apart",
  "a vent near the edge brought in fresh air",
  "a waxed floor makes us lose balance",
  "a whiff of it will cure the most stubborn cold",
  "a white silk jacket goes with any shoes",
  "a wisp of cloud hung in the blue air",
  "a yacht slid around the point into the bay",
  "a young child should not suffer fright",
  "a zestful food is the hot cross bun",
  "acid burns holes in wool cloth",
  "act on these orders with great speed",
  "add salt before you fry the egg",
  "add the column and put the sum here",
  "add the store s account to the last cent",
  "add the sum to the product of these 3",
  "adding fast leads to wrong sums",
  "after the dance they went straight home",
  "all sat frozen and watched the screen",
  "always close the barn door tight",
  "an abrupt start does not win the prize",
  "at night the alarm roused him from a deep sleep",
  "at that high level the air is pure",
  "bad nerves are jangled by a door slam",
  "bail the boat to stop it from sinking",
  "bathe and relax in the cool green grass",
  "be sure to set that lamp firmly in the hole",
  "beat the dust from the rug onto the lawn",
  "beef is scarcer than some lamb",
  "better hash is made of rare beef"
];

// ============= Tests =============

describe('Transcript Matching', () => {
  test('analyzes transcripts and reports results', () => {
    const results = analyzeTranscripts(expectedSentences, actualText);

    const totalIssues = results.stats.partial + results.stats.missing;
    const exactPct = Math.round((results.stats.exact / results.stats.total) * 100);
    const partialPct = Math.round((results.stats.partial / results.stats.total) * 100);
    const missingPct = Math.round((results.stats.missing / results.stats.total) * 100);
    const issuesPct = Math.round((totalIssues / results.stats.total) * 100);

    console.log('\n=== ANALYSIS RESULTS ===');
    console.log(`Total sentences: ${results.stats.total}`);
    console.log(`Exact matches: ${results.stats.exact} (${exactPct}%)`);
    console.log(`Partial matches: ${results.stats.partial} (${partialPct}%)`);
    console.log(`  - Missing start: ${results.stats.missingStart}`);
    console.log(`  - Missing end: ${results.stats.missingEnd}`);
    console.log(`  - Word substitution: ${results.stats.wordSubstitution}`);
    console.log(`  - Extra words: ${results.stats.extraWords}`);
    console.log(`  - Other: ${results.stats.partial - results.stats.missingStart - results.stats.missingEnd - results.stats.wordSubstitution - results.stats.extraWords}`);
    console.log(`No matches: ${results.stats.missing} (${missingPct}%)`);
    console.log(`---`);
    console.log(`Total with issues: ${totalIssues} (${issuesPct}%)`);

    console.log('\n=== PARTIAL MATCHES ===');
    results.partialMatches.forEach(m => {
      const typeLabel = {
        missingStart: '[MISSING START]',
        missingEnd: '[MISSING END]',
        wordSubstitution: '[SUBSTITUTION]',
        extraWords: '[EXTRA WORDS]',
        other: '[OTHER]'
      }[m.divergenceType] || '';
      console.log(`#${m.idx + 1} (${Math.round(m.similarity * 100)}%) ${typeLabel}`);
      console.log(`  Expected: ${m.sentence}`);
      console.log(`  Actual:   ${m.actual}`);
    });

    console.log('\n=== NO MATCHES ===');
    results.noMatches.forEach(m => {
      console.log(`#${m.idx + 1}: ${m.sentence}`);
    });

    // Basic assertions
    assert.ok(results.stats.exact > 0, 'Should have some exact matches');
    assert.ok(results.stats.total === expectedSentences.length, 'Should process all sentences');
  });

  test('should not match sentence to wrong text', () => {
    // Sentence #5 "a break in the dam almost caused a flood" should NOT match
    // "a bowl of rice is free with the chicken stew"
    const sentence = "a break in the dam almost caused a flood";
    const idx = 4; // 0-indexed
    const match = findBestPartialMatch(sentence, idx, actualText, expectedSentences);

    if (match) {
      console.log(`\nSentence #5 matched: "${match.text}" (${Math.round(match.similarity * 100)}%)`);
      // If it matched, it should NOT be "a bowl of rice..."
      assert.ok(
        !match.text.includes('bowl of rice'),
        'Should not match "a bowl of rice" text'
      );
    } else {
      console.log('\nSentence #5: No match found (correct - it was missing from actual)');
    }
  });

  test('partial matches should have reasonable similarity', () => {
    const results = analyzeTranscripts(expectedSentences, actualText);

    const badMatches = results.partialMatches.filter(m => {
      // Check if the matched text is clearly from a different sentence
      const matchLower = m.actual.toLowerCase();
      const sentenceLower = m.sentence.toLowerCase();

      // Find if any other sentence is a much better match for this actual text
      for (const other of expectedSentences) {
        if (other === m.sentence) continue;
        const otherLower = other.toLowerCase();
        const otherDist = levenshtein(otherLower, matchLower);
        const otherSim = 1 - (otherDist / Math.max(otherLower.length, matchLower.length));

        if (otherSim > m.similarity + 0.1) {
          console.log(`\nBAD MATCH DETECTED:`);
          console.log(`  Sentence: ${m.sentence}`);
          console.log(`  Matched:  ${m.actual} (${Math.round(m.similarity * 100)}%)`);
          console.log(`  But "${other}" is ${Math.round(otherSim * 100)}% similar to matched text`);
          return true;
        }
      }
      return false;
    });

    assert.strictEqual(badMatches.length, 0, `Found ${badMatches.length} bad matches`);
  });
});

// Export for potential reuse
module.exports = { levenshtein, findBestPartialMatch, analyzeTranscripts };
