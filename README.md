# Olympic athlete data pipelines

Фінальний проєкт Data Engineering. Автор — Андрій Засуха.

Проєкт містить потоковий конвеєр MySQL → Kafka → Spark → Kafka та MySQL і пакетний конвеєр CSV → bronze → silver → gold під керуванням Airflow. Локальна конфігурація відповідає уточненню ментора: власні Docker-контейнери, без доступів до інфраструктури курсу.

## Середовище

Docker Compose запускає MySQL 8.4.7, Kafka 3.9.1, PostgreSQL для метаданих Airflow, Airflow 2.10.5 і Spark 3.5.3. Spark працює в режимі `local[2]` усередині контейнера із Java 17. Airflow викликає його через `SparkSubmitOperator` зі з'єднанням `spark_default`.

Спільний volume `project-data` змонтований як `/opt/project-data`. Він містить `landing`, `bronze`, `silver`, `gold`. Окремі volumes зберігають дані сервісів, журнали Airflow і checkpoint стримінгу. На хост відкрито лише Airflow UI — `http://localhost:8080`.

## Запуск

Потрібні Docker із Compose v2 та Python 3 для створення `.env`. Для локального стенда доцільно виділити Docker 8 ГБ RAM. Команди виконуються в каталозі проєкту.

```bash
python setup_env.py
docker compose build
docker compose up -d mysql kafka postgres
```

`setup_env.py` генерує власні випадкові паролі та ключі. Існуючий `.env` зберігається без змін. Якщо Python не встановлено на хості, першу команду можна замінити на `docker run --rm -v "${PWD}:/work" -w /work python:3.12-slim python setup_env.py`. Файл виключений із Git і Docker build context.

### Частина 1

```bash
docker compose run --rm tools import_local_mysql.py
docker compose run --rm tools init_topics.py
docker compose run --rm spark test_transformations.py
docker compose run --rm spark produce_events.py
docker compose run --rm spark streaming_solution.py --available-now --checkpoint /opt/checkpoints/athlete_stats
docker compose run --rm tools consume_stats.py --limit 2
docker compose run --rm tools show_mysql.py
docker compose run --rm tools verify_results.py
```

Імпорт завантажує повні офіційні CSV у `olympic_dataset.athlete_bio` та `olympic_dataset.athlete_event_results`. Уже заповнені таблиці пропускаються. Вхідний топік — `athlete_event_results`, вихідний — `athlete_avg_stats`. Результат записується в `olympic_dataset.athlete_avg_stats`.

`--available-now` обробляє всі наявні повідомлення через Structured Streaming і завершує роботу. Без цього прапорця процес працює безперервно з інтервалом 10 секунд. Повторний запуск стримінгу з тим самим checkpoint продовжує читання зі збережених offsets. Продюсер публікує повну таблицю при кожному запуску, тому в одному експерименті він запускається один раз.

Етапи 1–6 позначено коментарями у `produce_events.py` та `streaming_solution.py`. Зріст і вага приводяться до double. Порожні, нечислові, нескінченні та непозитивні значення відкидаються. Об'єднання виконується за `athlete_id`. Для `country_noc` використовується країна конкретного виступу з таблиці результатів, стать береться з біографії. Відсутність медалі позначається `No medal`.

Агрегація накопичувальна за `sport`, `medal`, `sex`, `country_noc`. Кожен виступ має однакову вагу у середньому, повторні виступи спортсмена враховуються окремо. `event_count` показує кількість об'єднаних виступів. У `foreachBatch` результат кешується, отримує UTC `timestamp` і `batch_id`, після чого записується в обидва приймачі. MySQL використовує `TIMESTAMP(6)`, JDBC примусово встановлює UTC для сесії.

MySQL зберігає історію оновлень. Для поточного значення групи слід вибирати найбільший `batch_id`, як у `verify.sql` та `show_mysql.py`. Запис у два приймачі має семантику at-least-once, спільної транзакції між Kafka та MySQL немає. Після збою між записами можливі дублікати, які виявляє `verify_results.py`. Checkpoint потрібно зберігати разом із вихідними даними експерименту.

### Частина 2

Локальна перевірка трьох Spark jobs до автоматизації:

```bash
docker compose run --rm spark landing_to_bronze.py --data-root /opt/project-data
docker compose run --rm spark bronze_to_silver.py --data-root /opt/project-data
docker compose run --rm spark silver_to_gold.py --data-root /opt/project-data
```

Запуск через Airflow:

```bash
docker compose up -d airflow-webserver airflow-scheduler
docker compose exec airflow-scheduler airflow dags trigger zasukha_final_project
```

Якщо scheduler ще не зареєстрував DAG, слід дочекатися появи `zasukha_final_project` в UI або в `airflow dags list`, а тоді запустити його. Логін міститься в `AIRFLOW_ADMIN_USER`, пароль — в `AIRFLOW_ADMIN_PASSWORD` локального `.env`.

DAG послідовно виконує `landing_to_bronze` → `bronze_to_silver` → `silver_to_gold`.

- `landing_to_bronze.py` завантажує оригінальні CSV, читає їх Spark і записує `bronze/{table}` у Parquet.
- `bronze_to_silver.py` застосовує Python UDF очищення до всіх текстових колонок, зберігає null, видаляє точні дублікати й записує `silver/{table}`. Некоректні числові діапазони у зрості чи вазі відкидаються до видалення символів, щоб `70-75` не перетворилося на `7075`.
- `silver_to_gold.py` об'єднує дві silver-таблиці, обчислює середні за чотирма вимірами, додає час і записує `gold/avg_stats`.

Кожен Spark job виконує `show()`. У Airflow ці таблиці доступні в Logs відповідного task run разом із часовими мітками. Текстовий UDF відповідає рекомендованому правилу курсу і видаляє пробіли та не-ASCII символи. Через очищення назв і дедублікацію результати batch не слід порівнювати зі streaming простим порівнянням усіх рядків.

## Підтверджена перевірка

Повний локальний прогін 20.11.2026 на реальних MySQL, Kafka, Spark та Airflow дав такі результати:

| Показник | Кількість |
|---|---:|
| Біографії у джерелі | 155 861 |
| Результати виступів у джерелі | 316 834 |
| Біографії після числової перевірки Spark | 104 151 |
| Об'єднані виступи у streaming | 226 884 |
| Аналітичні групи у streaming | 10 879 |
| Оновлення в кожному приймачі | 11 014 |
| Мікробатчі | 4 |
| Результати виступів у silver | 315 626 |
| Групи у gold | 10 879 |

Всі потокові середні звірено з незалежною агрегацією CSV. Прочитані назад Kafka та MySQL збіглися за значеннями й часом. Три Spark jobs виконано окремо і через `DAG.test()` із `SparkSubmitOperator`. Журнали й машинний результат перевірки збережені в `evidence/`.

Звіт із результатами обох частин — [report.docx](report.docx). Оригінальні зображення доступні у [screenshots/](screenshots/). Для streaming знято фактичний вивід клієнтів MySQL і Kafka 26.11.2026. Для batch наведено журнали трьох Spark-задач із часовими мітками та граф завершеного запуску Airflow 27.11.2026. Граф експортовано штатною функцією Airflow з фактичними станами TaskInstance.

Застосунки виконувалися локально як окремі процеси. Конфігурацію Docker Compose перевірено командою `docker compose config`; наскрізний контейнерний запуск не перевірено.

## Джерела

- https://ftp.goit.study/neoversity/athlete_bio.csv
- https://ftp.goit.study/neoversity/athlete_event_results.csv
- https://spark.apache.org/docs/3.5.7/structured-streaming-programming-guide.html
- https://airflow.apache.org/docs/apache-airflow/2.10.5/howto/docker-compose/index.html
