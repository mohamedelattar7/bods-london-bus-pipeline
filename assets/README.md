# Assets / Diagrams

This folder is for visual assets that make your repo more impressive to hiring managers.

---

## Recommended Diagrams to Add

### 1. Architecture Diagram (`architecture-diagram.png`)
**What it shows:** The full data pipeline from source → ingestion → storage → processing → analysis.

**Why it matters:** This is the first thing people look at. A clean diagram instantly communicates the complexity and professionalism of your project.

**How to create it:**
- **Option A — draw.io (free, easiest):**
  1. Go to [draw.io](https://app.diagrams.net) or use the VS Code extension
  2. Use these shapes/colors:
     - **Blue boxes** for data sources (BODS API)
     - **Orange boxes** for ingestion (Apache NiFi)
     - **Green boxes** for storage (MinIO)
     - **Purple boxes** for processing (Apache Spark)
     - **Yellow boxes** for analysis (Jupyter)
  3. Add arrows showing data flow direction
  4. Export as PNG (File → Export as → PNG, check "Border" and "Crop to content")
  5. Save as `assets/architecture-diagram.png`

- **Option B — Excalidraw (free, hand-drawn style):**
  1. Go to [excalidraw.com](https://excalidraw.com)
  2. Use the "Hand-drawn" style for a modern, friendly look
  3. Export as PNG
  4. Save as `assets/architecture-diagram.png`

- **Option C — Canva (free tier):**
  1. Go to [canva.com](https://canva.com)
  2. Search "flowchart" or "data pipeline" templates
  3. Customize with your tech stack names
  4. Export as PNG

**What to include in the diagram:**
```
[BODS API] → [NiFi Timetables Flow] → [MinIO raw-bods bucket] → [Spark] → [Jupyter]
              ↗                                    ↗
[BODS API] → [NiFi Vehicle Flow]  → [MinIO raw-bods bucket] → [Spark] → [Jupyter]
```

**Pro tip:** Add a small legend showing what each color means. Keep it under 1200px wide so it renders nicely on GitHub without scrolling.

---

### 2. NiFi Flow Screenshots (`nifi-flow-overview.png`, `nifi-flow-timetables.png`, `nifi-flow-vehicle-location.png`)
**What they show:** The actual NiFi canvas — the process group overview, and the connected-processor detail for each of the two flows.

**Why it matters:** Proves you actually built the pipeline, not just wrote about it.

**Status:** ✅ Done — added as three separate images (one overview + one per flow) rather than a single combined screenshot, since each flow's processor graph is clearer on its own. Embedded in `README.md` under "Ingestion (Apache NiFi)".

**Privacy check performed:** No NiFi server IP/hostname, no credentials in processor property panels, no local usernames visible in any of the three screenshots.

---

### 3. Sample Analysis Outputs (2-3 screenshots)
**What they show:** Key charts or tables from your Spark analysis.

**Why it matters:** Hiring managers want to see that your pipeline produces real, actionable insights.

**Best candidates from your project:**
- **Delay severity by line** — a bar chart or table showing which lines had the most delays
- **Busiest vs. quietest stops** — a ranked list or map visualization
- **Average speed by line** — a simple bar chart

**How to create them:**
1. Open your Jupyter notebook
2. Re-run the cells that produce the outputs you want to showcase
3. When the chart/table appears, take a clean screenshot
4. Crop tightly around the output (remove code cells, menus, etc.)
5. Save as:
   - `assets/sample-delay-analysis.png`
   - `assets/sample-busiest-stops.png`
   - `assets/sample-speed-analysis.png`

**Pro tip:** If you have charts with matplotlib/Plotly, you can also save them directly:
```python
plt.savefig('assets/sample-delay-analysis.png', dpi=150, bbox_inches='tight')
```

---

## How to Add These to Your Repo

### Step 1: Save the image files
Put them in this `assets/` folder with the exact filenames above.

### Step 2: Update README.md
Open `README.md` and find the placeholder comments like:
```markdown
<!-- Replace the line below with your actual diagram: -->
<!-- ![Architecture Diagram](assets/architecture-diagram.png) -->
```

Uncomment them by removing the `<!--` and `-->`:
```markdown
![Architecture Diagram](assets/architecture-diagram.png)
```

### Step 3: Stage and commit
```bash
git add assets/
git commit -m "Add architecture diagram and sample analysis outputs"
git push
```

---

## Quick Reference: Image Sizes

| Image | Recommended Size | Max Width |
|-------|-----------------|-----------|
| Architecture diagram | 1200 x 600 px | 1200px |
| NiFi screenshot | 1600 x 900 px | 1200px (GitHub will scale) |
| Analysis charts | 800 x 500 px | 800px |

---

## Don't Have Time Right Now?

That's fine! Your repo is already professional without diagrams. You can:
1. Push the repo as-is now
2. Come back later and add diagrams
3. Just commit and push the new `assets/` folder when ready

The placeholders in `README.md` will remind you what to add.
