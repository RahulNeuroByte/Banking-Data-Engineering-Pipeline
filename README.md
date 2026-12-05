# Banking-Data-Engineering-Pipeline
This is an end to end Banking data automation capstone project build on Azure Databricks, PySpark, Azure Data Lake Storage Gen2 (ADLS), Delta Lake, Databricks SQL, Auto Loader, Databricks Workflows.
Capstone Project: End-to-End Banking Data Engineering Pipeline Using Azure Databricks, PySpark and ADLS Gen2
Project Name: banking-data-engineering-platform
Technology Stack: Azure Databricks, PySpark, Azure Data Lake Storage Gen2 (ADLS), Delta Lake, Databricks SQL, Auto Loader, Databricks Workflows
1. Project Objective
The objective of this capstone project is to design and develop an end-to-end banking data engineering platform using Azure Databricks and PySpark.
The project involves ingesting customer master data and banking transaction records from Azure Data Lake Storage (ADLS Gen2), processing and transforming the data using PySpark, implementing data quality validations, and organizing the data using the Medallion Architecture (Bronze, Silver and Gold).
The solution must support both initial batch ingestion and incremental data ingestion using Databricks Auto Loader. Students must implement different types of joins to integrate customer and transaction datasets, perform business transformations, and develop analytical datasets for banking operations.
The final solution must include performance optimization techniques, interactive SQL dashboards, and automated pipeline orchestration using Databricks Workflows.
2. Problem Statement
A leading banking organization manages thousands of customer accounts and millions of financial transactions across its banking systems. The organization receives customer master information and daily transaction records from different banking applications. These datasets are periodically exported as CSV files and stored in Azure Data Lake Storage Gen2.
The banking organization wants to build a centralized data engineering platform to integrate customer and transaction information, maintain data quality, process continuously arriving transaction files, and generate reliable business insights.
•
You are assigned the role of a Data Engineer responsible for developing a scalable and automated banking data engineering pipeline using Azure Databricks.
•
Your responsibility is to ingest customer and transaction datasets from ADLS Gen2, process the data using PySpark, implement data validation and cleansing, integrate the datasets using different join operations, and organize the data into Bronze, Silver and Gold layers.
•
You must also implement incremental transaction ingestion using Auto Loader, optimize Spark processing performance, create business-ready analytical datasets, and develop interactive Databricks SQL dashboards.
•
Finally, automate the complete ETL pipeline using Databricks Workflows by implementing task dependencies, scheduling, retries and monitoring.
•
The final solution should provide banking management with a reliable and centralized data platform for customer analytics, transaction monitoring and operational reporting.
3. Dataset Requirements
The project will use two primary datasets: Customers and Transactions.
3.1 Customer Dataset
File Name: customers.csv
This dataset contains customer master information maintained by the banking organization.
Column Name
Description
customer_id
Unique customer identifier
full_name
Customer full name
gender
Male/Female
age
Customer age
date_of_birth
Customer date of birth
city
Customer city
state
Customer state
pin_code
Customer residential PIN code
phone_number
Customer registered contact number
email
Customer registered email address
marital_status
Single/Married/Divorced/Widowed
occupation
Salaried/Self-employed/Business owner/Professional/Student/Retired/Homemaker
annual_income
Customer's annual income in INR
account_type
Savings/Current/Salary
account_number
Bank account number
ifsc_code
Bank branch IFSC code
home_branch_id
Customer's home branch identifier
home_branch_name
Customer's home branch name
account_open_date
Date on which the bank account was opened
account_status
Active/Inactive/Blocked/Dormant/Closed
kyc_status
Verified/Pending/Rejected/Expired
last_kyc_date
Date of last KYC verification
customer_segment
Mass/Classic/Premium/Wealth
risk_category
Low/Medium/High
internet_banking_enabled
Indicates whether internet banking is enabled (Yes/No)
preferred_language
Customer's preferred communication language
pan_number_masked
Masked PAN identifier
aadhaar_number_masked
Masked Aadhaar identifier
opening_balance
Initial account balance in INR
account_currency
Currency maintained for the account (INR)
3.2 Transaction Dataset
File Name: transactions.csv
This dataset contains financial transactions performed by customers.
Column Name
Description
transaction_id
Unique transaction identifier
customer_id
Customer identifier associated with the transaction
account_number
Bank account number associated with the transaction
transaction_date
Transaction date and time
transaction_type
Deposit/Withdrawal/Transfer
amount
Transaction amount
currency
Transaction currency (INR)
transaction_mode
UPI/NEFT/IMPS/ATM/Cash/POS/Net Banking/Cheque/Auto Debit
channel
Mobile App/Internet Banking/ATM/Branch/POS Terminal/UPI App/API
transaction_status
Success/Failed/Pending/Reversed
branch_id
Bank branch identifier
branch_name
Bank branch name
merchant_category
Shopping/Food/Travel/Utilities/Healthcare/Education/Fuel/Entertainment/Rent/Others
narration
Description or purpose of the transaction
reference_number
Unique transaction reference number used for tracking
counterparty_name
Name of the beneficiary, merchant or other party involved in the transaction
is_reversal
Indicates whether the transaction is reversed (Yes/No)
transaction_fee
Fee charged for processing the transaction
gst_amount
GST amount charged on the transaction fee
device_type
Device used to initiate the transaction (Android/iOS/Windows/MacOS/ATM/Branch Terminal)
transaction_country
Country from which the transaction originated
value_date
Date on which the transaction becomes effective for banking or settlement purposes
fraud_risk_score
Transaction risk score ranging from 0 to 1; higher values indicate higher assessed risk
balance_after_transaction
Simplified account balance after processing the transaction
4. ADLS Gen2 Storage Architecture
Create an Azure Storage Account with Hierarchical Namespace enabled.
5. Project Implementation Requirements
a.
Data Ingestion: Ingest customer and transaction CSV files from Azure Data Lake Storage (ADLS Gen2) into Azure Databricks using PySpark.
b.
Incremental Ingestion: Implement Databricks Auto Loader to automatically detect and ingest newly arriving transaction files without unnecessarily reprocessing previously processed files.
c.
Medallion Architecture: Implement Bronze, Silver, and Gold layers using Delta Lake to manage raw, cleansed, and business-ready banking data.
d.
Data Quality and Validation: Implement PySpark-based validation checks to identify duplicate records, missing values, invalid transaction amounts, incorrect dates, and transactions associated with non-existing customers. Maintain separate datasets for rejected records.
e.
Data Transformation and Joins: Perform different types of joins between customer and transaction datasets. Identify customers without transactions, customers with multiple transactions, and customer-wise deposit and withdrawal summaries.
f.
Performance Optimization: Apply Spark optimization techniques such as repartitioning, coalescing, broadcast joins, caching, partitioning, OPTIMIZE, and Z-Ordering wherever appropriate. Compare execution performance before and after optimization.
g.
Gold Layer Analytics: Develop business-ready analytical tables containing customer summaries, daily transaction summaries, branch performance, transaction mode analysis, and failed transaction reports.
h.
SQL Visualization Dashboard: Create interactive Databricks SQL dashboards to visualize banking KPIs, customer activity, transaction trends, deposit and withdrawal patterns, and branch-wise performance.
i.
Databricks Workflows: Create automated workflows with multiple dependent tasks for ingestion, data validation, Bronze-to-Silver transformations, Gold-layer aggregations, and pipeline execution monitoring. Configure scheduling, retries, and failure notifications.
7. Project Testing and Validation Requirements
Students must test the pipeline using both valid and intentionally corrupted datasets.
The following scenarios must be tested:
Test Case
Expected Behaviour
New transaction CSV uploaded
Auto Loader detects and processes new files
Previously processed file
No unnecessary duplicate ingestion
Duplicate transaction ID
Duplicate record identified
NULL customer ID
Record rejected
Negative transaction amount
Record rejected
Invalid transaction date
Record rejected
Unknown customer ID
Referential integrity failure identified
Invalid transaction mode
Record rejected
Empty customer file
Pipeline handles the condition appropriately
Missing transaction file
Pipeline reports source data unavailability
Workflow task failure
Retry and failure notification mechanisms operate
8. Project Deliverables
Students must submit the following deliverables:
8.1 Technical Implementation
•
Azure Storage Account and ADLS Gen2 configuration.
•
Azure Databricks workspace configuration.
•
Secure ADLS connectivity implementation.
•
Customer and transaction CSV source datasets.
•
PySpark batch ingestion notebooks.
•
Auto Loader incremental ingestion implementation.
•
Bronze, Silver and Gold Delta tables.
•
PySpark data validation and cleansing notebooks.
•
Customer and transaction join implementations.
•
Performance optimization notebook.
•
Gold analytical tables.
•
Databricks SQL dashboard.
•
Databricks Workflow configuration and execution results.
8.2 Project Documentation
Submit a professional project report covering all the stages of project.
8.3 Required Screenshots
Students must provide screenshots demonstrating:
•
Azure Storage Account and ADLS container.
•
Customer and transaction CSV files in ADLS.
•
Databricks access to ADLS.
•
Auto Loader configuration and incremental ingestion.
•
Bronze, Silver and Gold Delta tables.
•
PySpark data quality validation results.
•
Customer-transaction join outputs.
•
Performance optimization results.
•
Databricks SQL dashboard.
•
Databricks Workflow task dependencies.
•
Successful workflow execution and job run history.
10. Final Project Expectations
At the end of this capstone project, students must demonstrate a complete end-to-end banking data engineering solution using Azure Databricks.
The solution should be capable of ingesting customer and transaction datasets from ADLS Gen2, processing incremental transaction files using Auto Loader, implementing data validation and cleansing, integrating datasets using PySpark joins, and generating business-ready analytical tables using the Medallion Architecture.
Students must demonstrate their understanding of Spark performance optimization, Delta Lake, Databricks SQL dashboards and workflow orchestration.
Final Outcome: A scalable and automated banking data engineering platform that transforms raw customer and transaction data into trusted, business-ready information for banking analytics, operational monitoring and management decision-making.
