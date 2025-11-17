# Используем образ Airflow 3.1, как и в твоем Astro-проекте
FROM apache/airflow:3.1.0

# Переключаемся на root, чтобы иметь права на установку
USER root

# Ты можешь добавить сюда OS-level зависимости, если они понадобятся
# RUN apt-get update && apt-get install -y ...

# Переключаемся обратно на пользователя airflow
USER airflow

# Копируем твои python-зависимости
COPY requirements.txt /requirements.txt

# Устанавливаем их
RUN pip install --user -r /requirements.txt