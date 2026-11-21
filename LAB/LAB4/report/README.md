# Lab 4 report

```
report/
├─ main.tex, preamble/, content/   LaTeX (same template as Lab 1), one file per service
├─ scripts/run_demo.sh             runs each service step by step and writes logs/
├─ logs/<step>.txt                 output, proof lines are wrapped in @@...@@ (green in the PDF)
├─ logs/raw/                       same output without the markers
├─ logs/history/                   older runs, moved here before a step is run again (never deleted)
└─ images/analyze_page.png         screenshot of the web page (take it by hand)
```

## Run (on the master VM)
1. Copy the LAB4 folder to the master (rsync or scp).
2. `cd LAB4 && report/scripts/run_demo.sh` (needs docker and kubectl; asks the sudo and worker ssh passwords once).
3. Copy `report/logs/` back to the Mac, add the screenshot, then `latexmk -pdf main.tex`.

Keep the logs: they are the proof. Missing logs or images show a TODO box in the PDF. Check logs for secrets before you submit.
