# Semantic cache threshold sweep (embed-default)

| threshold | precision | recall | wrong hits |
|---|---|---|---|
| 0.70 | 0.54 | 0.58 | 6 |
| 0.72 | 0.54 | 0.58 | 6 |
| 0.74 | 0.70 | 0.58 | 3 |
| 0.76 | 0.67 | 0.50 | 3 |
| 0.78 | 0.67 | 0.50 | 3 |
| 0.80 | 0.86 | 0.50 | 1 |
| 0.82 | 0.83 | 0.42 | 1 |
| 0.84 | 1.00 | 0.42 | 0 |
| 0.86 | 1.00 | 0.33 | 0 |
| 0.88 | 1.00 | 0.33 | 0 |
| 0.90 | 1.00 | 0.33 | 0 |
| 0.92 | 1.00 | 0.33 | 0 |
| 0.94 | 1.00 | 0.17 | 0 |
| 0.96 | 1.00 | 0.17 | 0 |
| 0.98 | 1.00 | 0.17 | 0 |

Closest near-miss pairs (the ones that bite):

- 0.828  'How much does the Plus plan cost per month?' vs 'How much does the Plus plan cost per year?'
- 0.792  'How long is version history kept on Plus?' vs 'How long is version history kept on Business?'
- 0.792  'How many notes are available offline on iOS?' vs 'How many notes are available offline on Android?'
- 0.737  'Where is EU customer data stored?' vs 'Where is US customer data stored?'
- 0.737  'Is two-factor authentication required?' vs 'Is two-factor authentication available?'

Hardest paraphrases (lowest similarity):

- 0.643  'Is my data encrypted at rest?' vs 'Are my notes encrypted at rest?'
- 0.680  'How much is the Business plan?' vs "What's the price of the Business plan?"
- 0.684  'Where is EU customer data stored?' vs 'Where do you store customer data for the EU?'
- 0.684  'Which identity providers support SSO?' vs 'What identity providers can I use for SSO?'
- 0.684  'Does offline mode work on Android?' vs 'Can I use offline mode on Android?'

Lowest threshold with no wrong hits on this set: 0.83 (recall 0.42). Recommended with a safety margin: SY_SEMANTIC_CACHE_THRESHOLD=0.86
