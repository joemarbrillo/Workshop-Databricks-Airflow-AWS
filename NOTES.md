# Move Databricks Data with Airflow to AWS Workshop

Our dataset are XML files to be processed from Databricks.



## Datasets
> Download the dataset at: http://archive.org/download/stackexchange
- ai.meta.stackexchange.com.7z


## Databricks
> Go to Databricks portal and let's create a catalog called `data_platform_workshop`

> Create a volume called `my_volume` inside `default` schema

> Upload the datasets Posts and Users xml into the my_volume in Databricks

> Switch to Workshop and create the folder `data_platform_workshop` 
> Create `bronze_posts` notebook in Databricks

> Open the new table in Catalog explorer

> Create the `bronze_users` notebook in Databricks

> For data quality, let's use Databricks DQX

[`The complete Databricks Notebooks`](databricks_notebooks/)


```bash
code bronze_posts_dqx.ipynb
pip install databricks-labs-dqx
```



## Airflow


## AWS

