# Living Visual HTML Reports & Communicate Agent Guide

A portable, work-ready Markdown reference you can drop into an AI agent's instruction file (e.g., `GEMINI.md`, `CLAUDE.md`, `.cursorrules`, or a custom skill) to get two reusable workflows:

1. **Living Visual HTML Reports** — layered, self-contained HTML reports with inline SVG diagrams that you can **append new concepts to** as a conversation grows.
2. **Communicate Agent (Layer 2)** — turns deep research reports into short, human-sounding outbound emails/messages that actually get replies.

---

## Part 1: Living Visual HTML Reports

### Core Rules (Copy Into Your Agent Instructions)

```markdown
## Visual HTML Reports
- Whenever creating architecture overviews, audits, strategy reviews, or multi-section guides:
  - Publish a self-contained HTML report to `<reports-dir>/<topic>/<YYYY-MM-DD>-<slug>.html`.
  - No external CDN dependencies (must work offline and over `file://` or localhost).
  - Adaptive light/dark theme (`<meta name="color-scheme" content="light dark">` + CSS `light-dark()` with `prefers-color-scheme` fallback) plus a manual Auto / Light / Dark toggle.
  - Structure reports in clear **layers**:
    - KPI / at-a-glance summary strip
    - Layered **inline SVG architecture diagrams** (Client → API/MCP → Domain Services → Data/Storage → Async/AI)
    - Responsive comparison tables, callouts, and an optional interactive `localStorage` checklist
    - Top navigation bar with a `← Reports Hub` link back to `../index.html`
  - Prepend a matching card into `#reports-grid` in `<reports-dir>/index.html`.
- **Appendable / Living Pattern:**
  - When the user asks follow-up questions that introduce a new layer or concept (e.g., adding an MCP layer, an AI vision pipeline, or a caching strategy), **append a new numbered section and inline SVG diagram** to the existing report instead of starting over.
  - Update the top table of contents (`.toc`) anchor links so every section is directly linkable.
- **Serving Locally (Private by Default):**
  - Serve `<reports-dir>` locally on `127.0.0.1:8765` only (never `0.0.0.0`) so chat responses can return clickable `http://localhost:8765/<topic>/<file>.html#section` links that open rendered in the browser.
  - Keep internal links relative (`../index.html`) so files still work if opened directly over `file://`.
```

### Minimal Local-Only Server (`serve_reports.py`)

Zero external dependencies — uses Python's built-in `http.server` bound strictly to `127.0.0.1`:

```python
"""Local-only static HTTP server for reports (bound to 127.0.0.1:8765)."""

from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import sys

HOST = "127.0.0.1"
PORT = 8765
REPORTS_DIR = str(Path(__file__).resolve().parent)


class QuietHandler(SimpleHTTPRequestHandler):
    def log_message(self, format: str, *args) -> None:
        return  # safe under pythonw / headless launchers


def main() -> None:
    handler = partial(QuietHandler, directory=REPORTS_DIR)
    try:
        server = ThreadingHTTPServer((HOST, PORT), handler)
    except OSError:
        sys.exit(0)  # already running
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
```

### Useful Prompts for Work

- **Start a report:** `"Create a living visual HTML report covering the current architecture, data stores, and API boundaries for <project>. Include inline SVG diagrams and add it to the reports hub."`
- **Append a new layer:** `"Add a new section and SVG diagram showing how <new concept — e.g., Kafka retry flow / MCP layer / Gemini image analysis> plugs into our existing layers. Link me straight to the new section."`
- **Compare options:** `"Add a side-by-side decision table comparing Option A vs. Option B with trade-offs and a clear recommendation."`

---

## Part 2: Communicate Agent (Layer 2 — Outbound Messages)

Two layers. **Never mix them.**

- **Layer 1 = Research** (for *you* to understand and decide). Lives in chat or the visual HTML report.
- **Layer 2 = Outbound email / message** (for *someone else* to read and reply to). Short, human, one clear ask.

> **Never paste or mirror a Layer 1 report into an email to another person.** Distill it. Only send full HTML dashboards to **yourself** (`self`).

### Usage Pattern

```text
/communicate <audience> <mode> @<source>
```

Examples:
- `/communicate manager proposal @2026-12-31-api-mcp-guide.html`
- `/communicate team protip @kafka-retry-notes.md`
- `/communicate stakeholders questions @migration-plan.html`

### 1. Pick the Mode (What Do You Need Back?)

| Mode | Use When | Structure | Word Cap |
| :--- | :--- | :--- | :--- |
| **Proposal** *(default)* | You want agreement or a choice | Recommendation (1–2 sentences) → 2–3 key facts → 1–2 yes/no or A/B asks | 80–140 words |
| **Pro Tip** | Sharing an actionable idea | The Idea → The Benefit → How to Track It (one measurable signal + when to check) | 75–120 words |
| **Questions** | Need fast answers from a busy pro | Context + deadline in one line → 1–3 numbered A/B or yes/no questions at the TOP (hard max 4) → optional 3-bullet context | 90–160 words |
| **FYI** | Passing info, no reply needed | Opener `"Quick FYI (no action needed):"` + takeaway → 2–3 bullets or one small table | 60–130 words |

> Polling 3+ people (dates, priorities, votes)? Link a quick form/poll inside the email instead of relying on "Reply All" threads.

### 2. Audience Template (Customize for Work)

| Audience Key | Default Mode | Tone | Length Cap | Sign-Off |
| :--- | :--- | :--- | :--- | :--- |
| `manager` | Proposal | Executive, bottom-line first (30-second read) | 80–120 words | Brief, direct |
| `team` | Pro Tip / FYI | Collaborative, practical, no fluff | 75–120 words | Casual |
| `stakeholders` | Questions / Proposal | Clear, decision-focused, plain English | 90–140 words | Professional |
| `external-vendor` | Questions | Direct, specific, numbered asks | 90–160 words | Formal |
| `self` | Full Report | Complete inline HTML dashboard + link/attachment allowed | No cap | None |

### 3. Anti-AI Writing Rules

1. **Lead with the human conclusion**, not the audit log.
2. **Round numbers** (`~$45k`, `~20% faster`). Use exact digits only for accounting/finance tie-outs or SLA checks.
3. **Bold only the key number or the ask.** If half the text is bold, it reads like AI.
4. **State the conclusion with its caveat in the same sentence.** Re-read: *could a skimmer reach the wrong conclusion?* If yes, fix it.
5. **Strip internal noise** — no raw tool names, internal IDs, or debug notes for outside recipients.
6. **No hero banners, KPI strips, `<code>` pills, or unsolicited report attachments** for emails to other people.
7. **Count words against the cap.** Over the cap = cut words, do not shrink the font.

### 4. Email-Safe HTML Rules

- Always output **HTML** (never raw Markdown or plain text).
- Use **inline CSS + `<table>` layouts only** — no `<style>` blocks, no CSS variables, no CSS Grid, no `linear-gradient`.
- Single column, **max width `580–600px`** so it reads cleanly on phones.
- **Always save as a Draft** for human review — never auto-send (even to yourself).

### 5. Follow-Up Tracking Line

End every drafted reply with one line stating:
- **Who** you're waiting on and **what reply/decision** you need.
- For **Pro Tip** mode, restate the **how-to-track signal** and when to check back.

---

## Part 3: GitHub Copilot Quick Setup (VS Code / Work)

### 1. Where to Put the Files

```text
your-repo/
├── .github/
│   ├── copilot-instructions.md       # Loaded automatically in Copilot Chat
│   └── prompts/
│       └── communicate.prompt.md     # Enables /communicate slash command
└── docs/
    └── reports/                      # Add to .gitignore if internal/sensitive
```

### 2. Minimal `.github/copilot-instructions.md`

```markdown
# Workspace Instructions

## Visual HTML Reports
- Save architecture reviews, audits, and multi-section guides as self-contained HTML files in `docs/reports/<topic>/<YYYY-MM-DD>-<slug>.html` (no external CDNs).
- Include adaptive light/dark theme (`color-scheme: light dark`, CSS `light-dark()` with `prefers-color-scheme` fallback), a top TOC, KPI strip, inline SVG diagrams, and a link back to `../index.html`.
- When follow-up questions add a new concept or layer, **append** a new numbered section and SVG diagram to the existing report instead of recreating it.
- Prepend new reports to `#reports-grid` in `docs/reports/index.html`.
- When serving locally, run `python serve_reports.py` bound strictly to `127.0.0.1:8765` and return `http://localhost:8765/...` links.

## Outbound Communication (Layer 2)
- Never paste a full research report into an email to someone else; distill it into 60–160 words with one clear ask.
- Use email-safe HTML (inline CSS + single-column `<table>`, max 600px; no `<style>` blocks, CSS variables, or Grid).
```

### 3. Reusable `.github/prompts/communicate.prompt.md`

```markdown
---
mode: agent
description: Turn a report or notes into a short, human-sounding HTML email draft for Outlook
---

Distill the referenced source into a **Layer 2 outbound email** (never mirror the full report).

1. Pick the mode: **Proposal** (80–140w), **Pro Tip** (75–120w), **Questions** (90–160w), or **FYI** (60–130w).
2. Follow anti-AI rules: lead with the conclusion, round numbers, bold only key numbers/asks, state caveats in the same sentence, strip internal tool/debug noise, and count words against the cap.
3. Write the email as **Outlook-safe HTML** (inline CSS, single-column `<table>`, max width `580–600px`, no `<style>` tags or CSS variables) to `docs/reports/scratch/email-draft.html`.
4. Return the subject line, mode, word count, and one line stating who you are waiting on and what reply you need.
```

### 4. Practical Work Tips

- **Outlook paste workflow (no email CLI required):** Open `docs/reports/scratch/email-draft.html` in your browser, press `Ctrl+A` → `Ctrl+C`, and paste straight into a new Outlook draft — inline table formatting stays intact.
- **No auto-start needed on locked-down PCs:** Just run `python serve_reports.py` on demand when you want `http://localhost:8765/...`, or open the `.html` files directly via `file://`.
- **Keep internal data local:** Add `docs/reports/` (or wherever you store internal reports) to `.gitignore` so work notes never get pushed by mistake.

