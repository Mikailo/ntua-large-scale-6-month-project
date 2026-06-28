# LLM Usage Declaration

**Tool used:** Claude (Anthropic)

The LLM was used as a coding assistant for the implementation work: explaining Spark concepts, suggesting API syntax, debugging, and reviewing my scripts. It had no access to the datasets, the cluster, or any execution results. All code was tested, debugged, and run by me on the laboratory Kubernetes infrastructure, and all design decisions and final results are my own.

## Επιπλέον Σκέψεις
Το υπόλοιπο εγγραφο δημιουργήθηκε από το Claude ζητοντας το να κανει ένα summary όλου του chat.

Η αναφορά  γράφηκε ανεξάρτητα και δε χρησιμοποιεί περιεχόμενο από κάποιο LLM.

## Per-section breakdown

| Section | Extent of LLM use 
|---|---|
| **Req. 1** — Format comparison & Parquet | Explained CSV limitations and format differences; helped with the conversion helper and timing pattern | 
| **Req. 2** — Query 1 (DF / DF+UDF / RDD) | Helped translate RDD logic to DataFrame and UDF; explained UDF vs native function performance 
| **Req. 3** — Query 2 (DF / SQL) | Helped translate the DataFrame version to the SQL API; explained window functions 
| **Req. 4** — Query 3 (DF / RDD) | Provided schemas; helped with GeoJSON flattening, income cleaning, and the RDD translation | 
| **Req. 5** — Query 4 (DF, scalability) | Helped fix the distance UDF and explained the physical plan output | 
| **Req. 6** — Hint Explanations | Explained the four join strategies and differences between them| 
| **Environment setup** | Helped diagnose `spark-submit` / HDFS errors 

## Notes

- No code was used verbatim without review and testing.
- The LLM also reviewed my finished scripts and flagged consistency/timing issues, which I then verified and fixed myself.
- All measurements and experiments were run by me on the lab infrastructure.
