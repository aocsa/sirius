# Persistent rank measurements

Four RTX PRO 6000 GPUs on one Linux host, local NVMe, release builds. Cold means a fresh set of worker processes, **not** a cold page cache. See [method and limits](README.md) and [individual trials](trials.jsonl).

All times in ms. End-to-end values and paired cold minus warm savings are median [min–max]. Setup is included only for cold; drain is always separate. Channels are part of setup and native time overlaps Execute. Do not sum medians.

## Mixed soak

100 reference-checked requests in one generation; four stable PIDs, engines, pools and exchanges. Each rank accepted one control connection and reported no active queries at every sample.

- rss_bytes: maximum growth above each rank’s first-cycle peak 15.92 MiB; maximum observed 9,708.93 MiB per rank.
- allocated_bytes: maximum growth above each rank’s first-cycle peak 0.00 MiB; maximum observed 0.00 MiB per rank.
- Drain: 1,264.75 ms.

### UDS · weather

- End to end: cold 3,924.37 [3,789.05–4,168.41]; warm 15.59 [14.43–16.11]. Paired savings 3,908.74 [3,773.74–4,152.83] ms.
- Savings in pair order (ms): 4,152.83, 3,908.74, 3,981.04, 3,773.74, 3,821.42.
- Cold medians (ms): setup 3855.57 (channels 485.93), plan 3.28, encode sample 0.009, prepare 0.95, execute 63.63 (slowest native rank 63.19), result 0.33, metrics 0.28, drain 1178.05. Median bytes: control 1,811, Arrow 712, peers 625. Max rank RSS 6,753.21 MiB.
- Warm medians (ms): setup 3890.27 (channels 486.19), plan 2.36, encode sample 0.006, prepare 0.38, execute 12.18 (slowest native rank 12.00), result 0.15, metrics 0.24, drain 1169.42. Median bytes: control 1,811, Arrow 712, peers 625. Max rank RSS 6,750.77 MiB. Max rank growth from primer 2.00 MiB.

### UDS · q1

- End to end: cold 4,007.22 [3,965.05–4,016.96]; warm 26.73 [26.22–27.54]. Paired savings 3,981.00 [3,938.09–3,990.74] ms.
- Savings in pair order (ms): 3,950.30, 3,981.00, 3,982.53, 3,938.09, 3,990.74.
- Cold medians (ms): setup 3891.45 (channels 485.04), plan 6.03, encode sample 0.022, prepare 1.04, execute 107.57 (slowest native rank 107.20), result 0.37, metrics 0.28, drain 1178.48. Median bytes: control 5,052, Arrow 2,056, peers 1,200. Max rank RSS 6,747.73 MiB.
- Warm medians (ms): setup 4019.73 (channels 485.54), plan 3.75, encode sample 0.016, prepare 0.55, execute 21.65 (slowest native rank 21.48), result 0.20, metrics 0.20, drain 1220.40. Median bytes: control 5,052, Arrow 2,056, peers 1,200. Max rank RSS 6,753.62 MiB. Max rank growth from primer 4.00 MiB.

### UDS · q6

- End to end: cold 3,931.76 [3,892.60–4,349.44]; warm 19.87 [19.51–20.27]. Paired savings 3,911.66 [3,872.33–4,329.93] ms.
- Savings in pair order (ms): 4,329.93, 3,872.33, 3,911.66, 3,902.57, 4,276.46.
- Cold medians (ms): setup 3830.23 (channels 485.14), plan 4.58, encode sample 0.016, prepare 0.90, execute 96.16 (slowest native rank 95.74), result 0.26, metrics 0.23, drain 1212.29. Median bytes: control 3,080, Arrow 392, peers 24. Max rank RSS 6,724.26 MiB.
- Warm medians (ms): setup 3911.33 (channels 485.14), plan 2.52, encode sample 0.012, prepare 0.43, execute 16.48 (slowest native rank 16.31), result 0.13, metrics 0.18, drain 1227.23. Median bytes: control 3,080, Arrow 392, peers 24. Max rank RSS 6,723.84 MiB. Max rank growth from primer 8.00 MiB.

### UDS · q3

- End to end: cold 5,013.88 [4,879.57–5,097.52]; warm 92.91 [89.12–96.37]. Paired savings 4,921.83 [4,783.20–5,008.40] ms.
- Savings in pair order (ms): 5,008.40, 4,997.21, 4,783.20, 4,829.83, 4,921.83.
- Cold medians (ms): setup 4020.70 (channels 485.12), plan 12.90, encode sample 0.024, prepare 1.17, execute 972.85 (slowest native rank 972.45), result 0.38, metrics 0.28, drain 1260.36. Median bytes: control 7,511, Arrow 1,032, peers 606,786,720. Max rank RSS 6,864.61 MiB.
- Warm medians (ms): setup 3877.45 (channels 485.18), plan 9.74, encode sample 0.022, prepare 0.65, execute 81.64 (slowest native rank 81.41), result 0.21, metrics 0.20, drain 1227.90. Median bytes: control 7,511, Arrow 1,032, peers 606,786,720. Max rank RSS 6,902.57 MiB. Max rank growth from primer 54.00 MiB.

### UDS · q5

- End to end: cold 4,892.67 [4,765.86–4,955.49]; warm 116.06 [109.74–119.64]. Paired savings 4,773.03 [4,656.12–4,836.75] ms.
- Savings in pair order (ms): 4,656.12, 4,809.49, 4,836.75, 4,729.72, 4,773.03.
- Cold medians (ms): setup 3860.16 (channels 485.07), plan 14.48, encode sample 0.032, prepare 1.47, execute 994.33 (slowest native rank 993.94), result 0.39, metrics 0.38, drain 1156.99. Median bytes: control 10,187, Arrow 648, peers 1,504,800,777. Max rank RSS 6,868.58 MiB.
- Warm medians (ms): setup 3872.00 (channels 486.18), plan 14.07, encode sample 0.030, prepare 0.97, execute 100.25 (slowest native rank 99.92), result 0.25, metrics 0.30, drain 1238.03. Median bytes: control 10,187, Arrow 648, peers 1,504,800,777. Max rank RSS 6,928.86 MiB. Max rank growth from primer 59.62 MiB.

### UDS · q12

- End to end: cold 4,837.87 [4,684.19–5,049.53]; warm 92.68 [90.09–105.49]. Paired savings 4,747.72 [4,594.10–4,956.85] ms.
- Savings in pair order (ms): 4,594.10, 4,923.50, 4,956.85, 4,697.63, 4,747.72.
- Cold medians (ms): setup 3987.39 (channels 485.05), plan 11.51, encode sample 0.026, prepare 1.19, execute 841.02 (slowest native rank 840.63), result 0.38, metrics 0.41, drain 1177.07. Median bytes: control 5,914, Arrow 776, peers 233,253,412. Max rank RSS 6,896.02 MiB.
- Warm medians (ms): setup 3920.00 (channels 485.12), plan 11.86, encode sample 0.023, prepare 0.80, execute 78.94 (slowest native rank 78.66), result 0.24, metrics 0.29, drain 1195.47. Median bytes: control 5,914, Arrow 776, peers 233,253,412. Max rank RSS 6,943.62 MiB. Max rank growth from primer 61.79 MiB.

### UDS · q12-filter

- End to end: cold 4,699.72 [4,560.27–4,800.27]; warm 91.58 [85.20–97.53]. Paired savings 4,603.61 [4,475.07–4,708.69] ms.
- Savings in pair order (ms): 4,496.44, 4,475.07, 4,609.94, 4,603.61, 4,708.69.
- Cold medians (ms): setup 3858.85 (channels 485.22), plan 11.14, encode sample 0.028, prepare 1.13, execute 826.97 (slowest native rank 826.65), result 0.47, metrics 0.33, drain 1176.18. Median bytes: control 5,982, Arrow 776, peers 15,871,325. Max rank RSS 6,895.93 MiB.
- Warm medians (ms): setup 4027.11 (channels 486.04), plan 10.49, encode sample 0.027, prepare 0.72, execute 80.18 (slowest native rank 79.98), result 0.24, metrics 0.20, drain 1236.05. Median bytes: control 5,982, Arrow 776, peers 15,871,325. Max rank RSS 6,933.65 MiB. Max rank growth from primer 56.00 MiB.

### UDS · q12-sf100

- End to end: cold 11,072.48 [10,984.85–11,227.99]; warm 456.79 [439.62–474.55]. Paired savings 10,615.23 [10,510.31–10,771.20] ms.
- Savings in pair order (ms): 10,602.05, 10,676.91, 10,771.20, 10,615.23, 10,510.31.
- Cold medians (ms): setup 3937.82 (channels 485.09), plan 77.36, encode sample 0.033, prepare 1.34, execute 7057.54 (slowest native rank 7057.19), result 0.49, metrics 0.37, drain 1199.00. Median bytes: control 10,267, Arrow 776, peers 2,332,441,718. Max rank RSS 9,048.31 MiB.
- Warm medians (ms): setup 3929.44 (channels 485.38), plan 77.70, encode sample 0.033, prepare 1.47, execute 379.64 (slowest native rank 379.32), result 0.29, metrics 0.29, drain 1273.78. Median bytes: control 10,267, Arrow 776, peers 2,332,441,718. Max rank RSS 9,058.15 MiB. Max rank growth from primer 31.02 MiB.

### UDS · q12-sf100-filter

- End to end: cold 11,199.75 [10,863.05–11,416.56]; warm 434.19 [394.67–460.76]. Paired savings 10,765.56 [10,468.38–10,955.80] ms.
- Savings in pair order (ms): 10,801.90, 10,955.80, 10,468.38, 10,765.56, 10,604.92.
- Cold medians (ms): setup 4050.21 (channels 485.95), plan 75.49, encode sample 0.031, prepare 1.34, execute 7071.60 (slowest native rank 7071.10), result 0.49, metrics 0.34, drain 1221.86. Median bytes: control 10,335, Arrow 776, peers 159,027,021. Max rank RSS 9,048.50 MiB.
- Warm medians (ms): setup 3866.51 (channels 485.15), plan 74.12, encode sample 0.032, prepare 1.16, execute 358.83 (slowest native rank 358.57), result 0.28, metrics 0.27, drain 1229.10. Median bytes: control 10,335, Arrow 776, peers 159,027,021. Max rank RSS 9,065.71 MiB. Max rank growth from primer 31.25 MiB.

### TCP · weather

- End to end: cold 4,066.93 [4,057.19–4,189.16]; warm 85.48 [83.64–85.63]. Paired savings 3,981.40 [3,972.69–4,103.68] ms.
- Savings in pair order (ms): 4,103.68, 3,981.40, 4,062.47, 3,972.69, 3,976.41.
- Cold medians (ms): setup 3956.57 (channels 487.06), plan 3.09, encode sample 0.009, prepare 0.91, execute 64.31 (slowest native rank 63.84), result 40.82, metrics 0.42, drain 1230.82. Median bytes: control 1,811, Arrow 712, peers 625. Max rank RSS 6,750.29 MiB.
- Warm medians (ms): setup 3910.89 (channels 486.64), plan 1.69, encode sample 0.006, prepare 0.41, execute 41.15 (slowest native rank 11.93), result 41.04, metrics 0.33, drain 1208.14. Median bytes: control 1,811, Arrow 712, peers 625. Max rank RSS 6,753.48 MiB. Max rank growth from primer 2.00 MiB.

### TCP · q12-sf100

- End to end: cold 11,115.73 [10,985.78–11,343.64]; warm 500.83 [453.72–506.59]. Paired savings 10,662.01 [10,484.96–10,837.05] ms.
- Savings in pair order (ms): 10,484.96, 10,837.05, 10,722.04, 10,662.01, 10,569.54.
- Cold medians (ms): setup 3942.99 (channels 487.06), plan 75.46, encode sample 0.033, prepare 1.53, execute 7055.98 (slowest native rank 7055.52), result 40.85, metrics 0.50, drain 1344.60. Median bytes: control 10,267, Arrow 776, peers 2,332,441,718. Max rank RSS 9,042.52 MiB.
- Warm medians (ms): setup 3953.63 (channels 486.98), plan 73.67, encode sample 0.035, prepare 1.17, execute 381.96 (slowest native rank 381.64), result 41.28, metrics 0.46, drain 1244.59. Median bytes: control 10,267, Arrow 776, peers 2,332,441,718. Max rank RSS 9,058.87 MiB. Max rank growth from primer 31.12 MiB.

### TCP · q12-sf100-filter

- End to end: cold 11,082.56 [10,986.28–11,223.10]; warm 459.74 [440.68–516.66]. Paired savings 10,633.68 [10,545.60–10,741.67] ms.
- Savings in pair order (ms): 10,545.60, 10,702.81, 10,555.42, 10,633.68, 10,741.67.
- Cold medians (ms): setup 3885.07 (channels 486.96), plan 76.97, encode sample 0.032, prepare 1.36, execute 7077.81 (slowest native rank 7077.44), result 41.36, metrics 0.55, drain 1187.83. Median bytes: control 10,335, Arrow 776, peers 159,027,021. Max rank RSS 9,041.20 MiB.
- Warm medians (ms): setup 4039.28 (channels 486.99), plan 76.39, encode sample 0.033, prepare 1.18, execute 343.07 (slowest native rank 342.82), result 41.16, metrics 0.42, drain 1227.08. Median bytes: control 10,335, Arrow 776, peers 159,027,021. Max rank RSS 9,061.91 MiB. Max rank growth from primer 27.38 MiB.
