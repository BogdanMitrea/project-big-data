"""Crop the dashboard screenshots (2160 x 1500 px) to the regions used as figures: screenshots/ -> figures/.
Needs Pillow. Boxes are (left, top, right, bottom) in screenshot pixels."""
from PIL import Image

MAIN = (600, 2070)  # dashboard body without the sidebar
CROPS = {
    "live_replay": (0, 90, 2070, 1370),                       # sidebar pipeline panel + status bar + KPIs + table
    "live_yahoo_charts": (MAIN[0], 670, MAIN[1], 1440),       # price/volume chart and volume alerts
    "history_performance": (MAIN[0], 370, MAIN[1], 1440),
    "history_correlation": (MAIN[0], 820, MAIN[1], 1460),
    "company_charts": (MAIN[0], 985, MAIN[1], 1400),          # revenue and net margin charts
}
for name, box in CROPS.items():
    Image.open(f"screenshots/{name}.png").crop(box).save(f"figures/{name}.png")
print("ok")
