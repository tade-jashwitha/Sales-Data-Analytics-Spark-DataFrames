# Expected analytical output

**Independently calculated from the supplied synthetic CSV; not a Spark execution log.**

- Raw records: 42
- Valid records: 36
- Invalid records: 6 (T037–T042)
- Total revenue: INR 818,940.00
- Total units: 357
- Transactions above INR 10,000: 21

## Transaction sales

| Transaction | Amount (INR) |
|---|---:|
| T001 | 45,000.00 |
| T002 | 36,000.00 |
| T003 | 14,400.00 |
| T004 | 6,000.00 |
| T005 | 16,500.00 |
| T006 | 17,000.00 |
| T007 | 8,400.00 |
| T008 | 13,500.00 |
| T009 | 13,200.00 |
| T010 | 9,000.00 |
| T011 | 4,500.00 |
| T012 | 4,200.00 |
| T013 | 90,000.00 |
| T014 | 54,000.00 |
| T015 | 16,200.00 |
| T016 | 7,200.00 |
| T017 | 22,000.00 |
| T018 | 25,500.00 |
| T019 | 9,000.00 |
| T020 | 15,000.00 |
| T021 | 15,400.00 |
| T022 | 9,450.00 |
| T023 | 4,680.00 |
| T024 | 4,550.00 |
| T025 | 135,000.00 |
| T026 | 72,000.00 |
| T027 | 18,000.00 |
| T028 | 8,400.00 |
| T029 | 27,500.00 |
| T030 | 34,000.00 |
| T031 | 9,600.00 |
| T032 | 16,500.00 |
| T033 | 17,600.00 |
| T034 | 9,900.00 |
| T035 | 4,860.00 |
| T036 | 4,900.00 |

## Category revenue

| Group | Revenue (INR) |
|---|---:|
| Electronics | 502,200.00 |
| Furniture | 142,500.00 |
| Clothing | 118,200.00 |
| Groceries | 56,040.00 |

## Location revenue

| Group | Revenue (INR) |
|---|---:|
| Bengaluru | 296,350.00 |
| Mumbai | 219,200.00 |
| Chennai | 169,480.00 |
| Delhi | 133,910.00 |

## Top 5 products by quantity

| Product | Units | Revenue (INR) |
|---|---:|---:|
| Cooking Oil | 78 | 14,040.00 |
| Rice Pack | 63 | 28,350.00 |
| T-Shirt | 45 | 27,000.00 |
| Coffee | 39 | 13,650.00 |
| Jeans | 30 | 45,000.00 |

## Transactions above INR 10,000

| Transaction | Amount (INR) |
|---|---:|
| T025 | 135,000.00 |
| T013 | 90,000.00 |
| T026 | 72,000.00 |
| T014 | 54,000.00 |
| T001 | 45,000.00 |
| T002 | 36,000.00 |
| T030 | 34,000.00 |
| T029 | 27,500.00 |
| T018 | 25,500.00 |
| T017 | 22,000.00 |
| T027 | 18,000.00 |
| T033 | 17,600.00 |
| T006 | 17,000.00 |
| T005 | 16,500.00 |
| T032 | 16,500.00 |
| T015 | 16,200.00 |
| T021 | 15,400.00 |
| T020 | 15,000.00 |
| T003 | 14,400.00 |
| T008 | 13,500.00 |
| T009 | 13,200.00 |

RDD and DataFrame category totals should be identical. Job IDs, timings, and physical plans depend on the runtime and must be captured from a real run.
