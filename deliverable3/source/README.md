# Regenerating Deliverable 3

Run from the `deliverable3/` folder, with the stack running (`make live` in `financial-market-big-data/`):

```bash
pip install playwright==1.49.1 pillow                          # uses the installed Google Chrome, no browser download
python source/capture_screenshots.py screenshots                # dashboard screenshots -> screenshots/
python source/crop_figures.py                                   # -> figures/
npm install docx && node source/make_document.js                # -> Deliverable3_Progress_Demonstration.docx
soffice --headless --convert-to pdf Deliverable3_Progress_Demonstration.docx
```
