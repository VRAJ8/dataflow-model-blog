# Never Wait for Completeness

**What Google's Dataflow Model taught me about real-time smoke alerts.** A review of Akidau et al.,
[*The Dataflow Model*](https://www.vldb.org/pvldb/vol8/p1792-Akidau.pdf) (PVLDB 2015), written while building
[SmokeStream](https://github.com/VRAJ8/smokestream), a real-time wildfire smoke alert pipeline on Kafka and Spark.

**Read it: [vraj8.github.io/dataflow-model-blog](https://vraj8.github.io/dataflow-model-blog/)** (14 min)

![How Google merged its batch and streaming systems into the Dataflow Model, and what came after](dataflow_lineage.png)

## What's in the review

- **The idea:** the paper's four questions (what, where, when, how) for any batch or streaming computation, and why
  "never wait for completeness" is the right default for unbounded data.
- **Four angles:** as a peer reviewer (accept, with a minor revision), as an industry funder, through the code
  (Apache Beam), and through the authors and the two Google teams behind it.
- **Eleven years later:** how the model aged, using the authors' own retrospective.
- **In practice:** how it shaped SmokeStream, where Spark drops late data that the Dataflow Model would re-fire on.

## Run the demo

[`watermark_demo.py`](watermark_demo.py) replays the paper's 10-reading example (Figure 5) through both ways of
handling late data. It needs only Python 3, with no dependencies:

```bash
python3 watermark_demo.py
```

```
1) Drop late data (Spark / SmokeStream)
 delay | counted | dropped | first window final at | windows still open
   0 m |   34/51 |  [8, 9] |                 12:07 | 1
   1 m |   42/51 |     [9] |                 12:07 | 1
   5 m |   51/51 |      [] |                 12:09 | 3

2) Re-fire on late data (Dataflow, accumulating)
  12:07  window [12:02, 12:04)  sum = 14  (on time)
  12:08  window [12:02, 12:04)  sum = 22  (late update)
```

Dropping is cheap and final but loses data unless you wait longer; re-firing is correct and early, but every
consumer has to handle updated answers.

## Files

| File | What it is |
| --- | --- |
| `index.html` | The review, published with GitHub Pages |
| `medium.html`, `medium/` | A version formatted for Medium, with figures and tables as images |
| `watermark_demo.py` | The late-data demo above |
| `dataflow_lineage.png` | The lineage figure |

Written for DATA 226 (Big Data and Warehousing) at San José State University, Fall 2026.
