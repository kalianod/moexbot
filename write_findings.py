from pathlib import Path
txt = """# FIZ account-cohort hypothesis: test results (2026-12-23)

Hypothesis: dense clustering of FIZ opened accounts (in time or in a price band)
raises the probability of a move against them; they then close near breakeven
("steam release"), which can be captured.

Data: futoi.db, candles_cache 5min + futoi_data clgroup=FIZ/YUR.
Symbols with >=5000 bars: CRU6, CRZ6, MXU6, MXZ6, SiU6, SiZ6.
SiZ6 24860 bars up to 2026-12-17 (contract expired). SiH7 2102 bars from 2026-12-11.

## 1. Time-density, 1h horizon (SiZ6, W=H=12 bars, top-20%)
LONG  n=4437 thr=99 acc  base .474 cond .501 lift +.026 CI[-.124,+.213] release_med .06
SHORT n=4466 thr=92 acc  base .521 cond .523 lift +.002 CI[-.162,+.142] release_med .04
-> no lift; almost no account release within 1 hour.

## 2. Price-band cohorts, 2-day horizon (SiZ6 only, band 25bp, Q=.90)
LONG  44 clusters thr=588 | adverse>=50bp .59 | BE-return .42 | MAE 69bp
      release_at_BE .46 | release_2d .85 | move detect->BE -4bp
SHORT 35 clusters thr=577 | adverse>=50bp .57 | BE-return .55 | MAE 64bp
      release_at_BE .58 | release_2d .12 | move detect->BE +4bp
-> looked promising, but only ~11 BE events per side; SiZ6 expiry contaminates release_2d.

## 3. Multi-symbol, expiry tail excluded (6 symbols, Q=.75, H=2 sessions)
LONG  342 clusters | adverse .70 | BE .65 | MAE 92bp | MFE 92bp | MFE>=50bp .70
      release_at_BE .19 | release_2d .40 | edge_2d -14bp
SHORT 327 clusters | adverse .70 | BE .63 | MAE 98bp | MFE 95bp | MFE>=50bp .69
      release_at_BE -.05 | release_2d .08 | edge_2d +17bp
-> both edge signs explained by common upward drift, not by crowd fading.

## 4. Controlled vs random entries (same symbols, same horizon, drift removed)
LONG  MFE>=50bp   cluster .702 control .653 diff +.048 CI[-.019,+.118] n=342/300
LONG  drift-adj   cluster +4.11 control +4.04 diff +0.07 CI[-26.85,+26.99]
LONG  BE-return   cluster .651 control .668 diff -.017 CI[-.108,+.076] n=238/196
SHORT MFE>=50bp   cluster .691 control .706 diff -.015 CI[-.088,+.055] n=327/303
SHORT drift-adj   cluster -4.29 control +2.06 diff -6.34 CI[-32.56,+20.99]
SHORT BE-return   cluster .629 control .626 diff +.003 CI[-.088,+.095] n=229/214
-> ALL CIs include zero. Clustering adds nothing over random entry.

## 5. Adding YUR opposite-side accumulation (the deferred condition)
Binary "YUR built opposite side at least once per session" is saturated
(pos=0.98-0.99 of bars) -> useless as a filter. Magnitude splits used instead.
LONG  J top-half  MFE +.034 CI[-.060,+.127] | edge -20.8 CI[-55.3,+11.3]
LONG  Jnet>0      MFE +.008 CI[-.091,+.108] | edge -13.5 CI[-47.7,+21.0]
SHORT J top-half  MFE -.016 CI[-.120,+.082] | edge  +3.8 CI[-31.1,+41.2]
SHORT Jnet>0      MFE +.046 CI[-.055,+.146] | edge  -6.5 CI[-42.9,+29.4]
-> ALL CIs include zero; 3 of 4 edge point estimates are NEGATIVE.

## Verdict
Not supported. No conditional lift in adverse-move probability, no excess
breakeven-return rate, no drift-adjusted edge, with or without the YUR condition.
Account release near breakeven is 0.19 (LONG) / -0.05 (SHORT) on 342/327 cohorts.

## Weak post-hoc pattern (NOT evidence)
release_at_BE is higher in the strong-YUR subgroup: LONG .39 vs -.09,
SHORT .14 vs -.15. Secondary metric, medians without CI, found after inspecting
data, across several tried configurations. Hypothesis-generating only.

## Method limits
- FUTOI is aggregate: no account IDs, no per-account entry prices. Cohort entry
  is a proxy (account-weighted average close of accumulation bars); "breakeven"
  is inferred from price revisiting that level, not observed.
- Gross open/close are not separable; only net account counts.
- 2-session windows overlap; bootstrap resampled events i.i.d., so CIs are
  if anything understated (conclusion of "no evidence" is unaffected).
- Several configurations were tried; further slicing would be parameter mining.
- No adequate holdout: SiH7/CRH7 have ~12 sessions, too few cohorts.

Scripts: prob_probe.py, cohort_probe.py, cohort_multi.py, cohort_control.py, cohort_jur.py
"""
Path('FIZ_COHORT_FINDINGS.md').write_text(txt, encoding='utf-8')
print('written', len(txt), 'bytes')
