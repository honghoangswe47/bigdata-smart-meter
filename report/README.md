# Final report (WBS 2.7.1) – LaTeX project

Same structure as the course's LaTeX report template: settings, packages, styles and macros in
`config/`, one file per section in `sections/`, appendices in `appendices/`.

## Build

Local (TeX Live / MacTeX):

```bash
cd report
latexmk -pdf main.tex        # pdfLaTeX + Biber; output main.pdf
```

Overleaf: upload this folder as a zip, set Compiler = **pdfLaTeX**, Main document = **main.tex**.
The bibliography uses **Biber**.

## Folder structure

```
main.tex                    Assembles everything
config/settings.tex         Names, IDs, course info, citation style, draft mode  <- edit first
config/packages.tex         All \usepackage lines
config/styles.tex           Colours, headings, header/footer, listing styles
config/commands.tex         Macros: \todoA \todoB \todoAll \tbd \evidencefig \evidencelisting \topic \cmd \field \file
frontmatter/                Title page, abstract
sections/01-...13-*.tex     One file per chapter
appendices/                 A: commands, B: materials index, C: contribution statements
figures/diagrams/           TikZ: architecture, Spark data flow
figures/charts/             Performance charts (copied from output/analysis/)
figures/screenshots/        Kibana dashboard screenshots
references.bib              Bibliography (APA 7 by default)
```

## Before submitting

1. Fill in `config/settings.tex`: university, faculty, group name, instructor, student IDs and
   Member B's name.
2. Resolve the coloured TODO notes (search the PDF for "[A]" and "[All]"): the Windows laptop
   check, the contribution statements and the video and repository links.
3. Re-check every reference in `references.bib` against its source.
4. Set `\draftfalse` in `config/settings.tex`, rebuild, and check that the PDF contains no
   "TBD" or "Missing evidence".

If the performance numbers change (a new campaign), re-run `src.analysis.analyze_results`, copy the
two PNGs from `output/analysis/` into `figures/charts/`, and update the performance and per-query
tables in `sections/10-results.tex` from `output/analysis/results_table.md` and `query_breakdown.md`.
