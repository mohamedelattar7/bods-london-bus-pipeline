# Notebooks

This directory contains the main analysis code for the BODS London Bus pipeline.

## Files

- **`bods-analysis.py`** — A sanitized Python script version of the original Jupyter notebook. This contains all the code cells, with markdown preserved as comments. It is easier to diff in Git and review on GitHub than a binary `.ipynb` file.

## About the Original Notebook

The original analysis was built and run in Jupyter Notebook using PySpark. The notebook performs:
1. Spark session configuration and MinIO connection setup
2. Loading and flattening of SIRI-VM vehicle location JSON
3. Parsing and flattening of TransXChange XML timetables
4. Data profiling and cleaning
5. GPS-to-stop matching and delay computation
6. Six business question analyses using Spark SQL and window functions

## If You Have the Original `.ipynb`

If you prefer to keep the `.ipynb` format in your repo, you can do so — but **before committing**, make sure to:

1. **Clear all outputs** (Cell → All Output → Clear in Jupyter)
2. **Redact credentials** in the first code cell:
   - Change `fs.s3a.access.key` from `"s3access"` to `"<YOUR_MINIO_ACCESS_KEY>"`
   - Change `fs.s3a.secret.key` from `"_s3access123$"` to `"<YOUR_MINIO_SECRET_KEY>"`
3. **Save** and then commit

## Converting Between Formats

You can convert the `.py` file back to `.ipynb` using Jupytext:

```bash
pip install jupytext
jupytext --to notebook bods-analysis.py
```

Or convert `.ipynb` to `.py`:

```bash
jupyter nbconvert --to script bods-analysis.ipynb
```
