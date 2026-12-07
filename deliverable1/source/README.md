# Regenerating Deliverable 1

Run from the `deliverable1/` folder:

```bash
../financial-market-big-data/.venv/bin/python source/make_diagram.py      # -> architecture_diagram.png (needs matplotlib)
npm install docx && node source/make_proposal.js                          # -> Deliverable1_Project_Proposal.docx
soffice --headless --convert-to pdf Deliverable1_Project_Proposal.docx    # -> PDF (LibreOffice)
```
