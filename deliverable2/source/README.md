# Regenerating Deliverable 2

The content is based on the team draft (`Deliverable2_Architecture_Review_Draft.docx`), corrected to match the
implementation. Run from the `deliverable2/` folder:

```bash
../financial-market-big-data/.venv/bin/python source/make_core_diagram.py   # -> core_architecture.png (Figure 1)
npm install docx && node source/make_document.js                            # -> Deliverable2_Architecture_Review.docx
soffice --headless --convert-to pdf Deliverable2_Architecture_Review.docx   # -> PDF (LibreOffice)
```

`make_diagram.py` draws the earlier, more detailed diagram (`refined_architecture.png`); it is not used in the current document.
