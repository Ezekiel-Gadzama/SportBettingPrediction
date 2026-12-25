# Laptop setup — SportBettingPrediction

## `run_all.ps1` — leave off during laptop migration

Do **not** run `run_all.ps1` on the new laptop as part of the Online Store / church handoff plan. It starts long-lived scrapers/betting UI processes (`philip_run_live_football_betting`, `football_scraper`, `ezekiel_run_live_football_betting`).

When you intentionally want the stack again:

```powershell
cd "C:\Users\<you>\PycharmProjects\SportBettingPrediction"
.\run_all.ps1
```

Until then, use individual scripts only if you need a one-off test.

Clone: `https://github.com/Ezekiel-Gadzama/SportBettingPrediction.git`