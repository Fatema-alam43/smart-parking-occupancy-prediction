# Worked example: Thursday 29 August 2019, 09:45

## Alerts (rule-based)
- No zone is forecast to pass 90% within the hour.

## LP result
- Solver status: Optimal
- Drivers expected next hour: 182
- Safe free bays (from P90): 302
- Drivers redirected: 23, total extra walking: 128.9 min
- Drivers who could not be placed: 0

## Per zone
| zone            |   capacity | now   | p50_1h   | p90_1h   |   free_safe |   demand |   lp_stay |   lp_redirected |   lp_received | alert   |
|:----------------|-----------:|:------|:---------|:---------|------------:|---------:|----------:|----------------:|--------------:|:--------|
| Banks           |         34 | 44%   | 51%      | 64%      |          12 |        5 |         5 |               0 |             3 |         |
| County          |         70 | 30%   | 51%      | 61%      |          27 |       10 |        10 |               0 |             5 |         |
| Family          |         48 | 40%   | 57%      | 68%      |          15 |        7 |         7 |               0 |             0 |         |
| Hardware        |         65 | 66%   | 78%      | 85%      |           9 |       16 |         9 |               7 |             0 |         |
| Hyatt           |         65 | 80%   | 83%      | 88%      |           7 |       12 |         7 |               5 |             0 |         |
| Library         |         64 | 62%   | 63%      | 68%      |          20 |        8 |         8 |               0 |             8 |         |
| Magistrates     |        108 | 35%   | 47%      | 54%      |          49 |       11 |        11 |               0 |             0 |         |
| McKillop        |         44 | 80%   | 80%      | 85%      |           6 |        9 |         6 |               3 |             0 |         |
| Mint            |         94 | 61%   | 67%      | 73%      |          25 |       18 |        18 |               0 |             0 |         |
| Princes Theatre |        140 | 51%   | 67%      | 76%      |          34 |       22 |        22 |               0 |             0 |         |
| Rialto          |         42 | 29%   | 51%      | 62%      |          16 |        4 |         4 |               0 |             0 |         |
| Supreme         |        107 | 66%   | 77%      | 83%      |          18 |       23 |        18 |               5 |             0 |         |
| Titles          |        150 | 43%   | 61%      | 67%      |          49 |       19 |        19 |               0 |             7 |         |
| Twin Towers     |         46 | 72%   | 72%      | 80%      |           9 |        9 |         9 |               0 |             0 |         |
| Windsor         |         44 | 66%   | 76%      | 84%      |           6 |        9 |         6 |               3 |             0 |         |