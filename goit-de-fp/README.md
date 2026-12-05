# GoIT Data Engineering — фінальний проєкт

Проєкт складається з двох незалежно перевірених частин.

## Частина 1. End-to-End Streaming Pipeline

Файл `part1/streaming_pipeline.py` реалізує повний маршрут:

`MySQL athlete_event_results -> Kafka -> Spark Structured Streaming -> Kafka + MySQL`

Статична таблиця `athlete_bio` читається з MySQL, очищається від порожніх і
нечислових значень `height`/`weight`, після чого виконується stream-static join.
Агрегати обчислюються за `sport`, `medal`, `sex`, `country_noc` і через
`foreachBatch` записуються у вихідний Kafka-топік та таблицю
`athlete_enriched_aggregates`.

Запуск Spark із потрібними конекторами:

```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7,com.mysql:mysql-connector-j:8.4.0 \
  part1/streaming_pipeline.py
```

Параметри підключення задаються змінними середовища, переліченими у
`.env.example`. Секрети в коді відсутні.

## Частина 2. End-to-End Batch Data Lake

Airflow DAG `part2/project_solution.py` послідовно виконує:

1. `landing_to_bronze.py` — CSV із FTP у Parquet `bronze/{table}`;
2. `bronze_to_silver.py` — очищення текстових колонок і дедублікація у
   `silver/{table}`;
3. `silver_to_gold.py` — join, агрегація та запис у `gold/avg_stats`.

Кожна Spark job завершується `df.show()`, тому таблиці видно в Airflow task logs.

## Докази виконання

У папці `screenshots/` збережено:

- результати streaming pipeline у MySQL і Kafka;
- `df.show()` із логів кожної з трьох Spark jobs;
- успішний Airflow Graph із трьома послідовними tasks.

Пояснення всіх етапів містяться в `goit-de-fp.ipynb`, а скриншоти з короткими
описами — у `ФП_Пилипенко_С_О.docx`.
