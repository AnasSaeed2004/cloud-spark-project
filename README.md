# Cloud-Based Parallel Data Processing Service

A web application for analyzing datasets with Apache Spark on the cloud. The user uploads a CSV, JSON or Parquet file, chooses an analysis, follows the job status, and views or downloads the results.

**Live application:** https://cloud-spark-project.onrender.com

The application runs on a free plan, so the first page may need about one minute to open.

## Architecture

![Architecture](docs/architecture.png)

- **Render:** hosts the Node.js server and the web page
- **Amazon S3:** stores the uploaded files and the results
- **AWS Glue 6.0:** runs the Spark jobs
- **DynamoDB:** saves the job history

## Analyses

| Analysis | Works with | Output |
|---|---|---|
| Basic analysis and data preparation | Any file | Measures, missing values, numeric statistics, before/after summary |
| K-Means clustering | Online Retail II columns | Silhouette scores, customer groups |
| Classification | Online Retail II columns | Model metrics, feature importance |
| Monthly sales | Online Retail II columns | Revenue, invoices and growth per month |
| FP-Growth | Online Retail II columns | Association rules, frequent itemsets |

The needed columns are: `Invoice`, `StockCode`, `Description`, `Quantity`, `InvoiceDate`, `Price`, `Customer ID`, `Country`.

## Project structure

```
backend/      Node.js server (Express)
frontend/     HTML, CSS and JavaScript
spark-jobs/   PySpark scripts for AWS Glue
docs/         Images for this file
```

The application uses two scripts: `analyze_job.py` and `ml_task_job.py`. For the experiments we used `clean_job.py`, `scale_job.py` and `benchmark_job.py`. The other scripts are the first version of each task.

## Run on your computer

You need Node.js and an AWS account.

1. Create these AWS resources in one region:
   - An S3 bucket. Write its name in the `BUCKET` value of the Spark scripts.
   - A DynamoDB table named `spark-jobs-history` with the key `jobId` (String).
   - Two Glue jobs named `analyze-job` and `ml-task-job`, using the scripts in `spark-jobs/`.
   - An IAM user for the server, with access only to these resources.

2. Create a file named `.env` in the main folder:

   ```
   AWS_REGION=your-region
   AWS_ACCESS_KEY_ID=your-key-id
   AWS_SECRET_ACCESS_KEY=your-secret-key
   S3_BUCKET=your-bucket-name
   ```

   Never upload this file to GitHub.

3. Install the packages and start the server:

   ```
   npm install
   npm start
   ```

4. Open http://localhost:3000

## Performance results

Execution time in seconds on 20,158,260 rows. Each configuration was run once.

| Machines | Basic analysis | Monthly sales | FP-Growth |
|---|---|---|---|
| 1 | 43.29 | 15.43 | 111.76 |
| 2 | 31.10 | 9.85 | 137.08 |
| 4 | 25.29 | 8.01 | 137.88 |
| 8 | 25.18 | 6.27 | 131.87 |

Glue uses one worker as the driver, so we used 2, 3, 5 and 9 workers to get 1, 2, 4 and 8 machines.

## Limits

- The maximum upload size is 60 MB.
- There are no user accounts, so all users share the same job history.

## Dataset

D. Chen, "Online Retail II," UCI Machine Learning Repository, 2012. https://doi.org/10.24432/C5CG6D

## Team

- Ezaldeen Abed-Alhamid Mortaga
- Tamer Mohammed Alqedra
- Anas Saeed Seyam

Cloud and Distributed Systems (SICT 4313), The Islamic University of Gaza
