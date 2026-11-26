# goit-de-hw-03

Домашнє завдання 3. Аналіз даних у PySpark.

## Запуск

```bash
pip install pyspark
python main.py
```

CSV-файли очікуються в папці `files/` (`users.csv`, `purchases.csv`, `products.csv`).

Сума покупки = `quantity * price`.

## Скриншоти

### 1. Завантаження CSV

![p1_1](screenshots/p1_load_data_1.png)

![p1_2](screenshots/p1_load_data_2.png)

### 2. Очищення (dropna)

![p2](screenshots/p2_clean_data.png)

### 3. Сума за категоріями

![p3](screenshots/p3_total_by_category.png)

### 4. Сума за категоріями, вік 18–25

![p4](screenshots/p4_total_by_category_18_25.png)

### 5. Частка (%) за категоріями, вік 18–25

![p5](screenshots/p5_share_by_category_18_25.png)

### 6. Топ-3 категорії, вік 18–25

![p6](screenshots/p6_top3_categories_18_25.png)

## Результат (етап 6)

| category | total_amount | percentage |
|---|---|---|
| Home | 361.1 | 29.9 |
| Sports | 310.5 | 25.71 |
| Electronics | 249.6 | 20.67 |
