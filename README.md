### Data Dictionary Discrepancy

The data dictionary contains an incorrect description of PRB utilization for vendor CHARLIE. On inspecting the actual KPI data, CHARLIE's `prb_util` values are stored as ratios (0–1), whereas other vendors' values are already percentages. Therefore, CHARLIE values are multiplied by 100 during processing to calculate the correct mean PRB percentage. The actual data was treated as the source of truth.
