FROM python:3.12-slim-bookworm

# PyTorch: по умолчанию CPU-сборка (образ в разы меньше).
# Для видеокарты NVIDIA соберите с индексом, подходящим вашей версии CUDA (https://pytorch.org):
#   docker compose build --build-arg TORCH_INDEX_URL=<индекс с pytorch.org>
ARG TORCH_INDEX_URL=https://download.pytorch.org/whl/cpu

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    YOLO_CONFIG_DIR=/tmp/Ultralytics

# библиотеки, которые нужны OpenCV внутри контейнера
RUN apt-get update \
    && apt-get install -y --no-install-recommends libgl1 libglib2.0-0 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# torch отдельным слоем: пересобирается только при смене индекса
RUN pip install torch torchvision --index-url ${TORCH_INDEX_URL}

COPY requirements.txt .
RUN pip install -r requirements.txt

# веса YOLO кладём в образ, чтобы контейнеру не требовался интернет при запуске
# (если файл не появился в /app/models, сборка упадёт здесь)
RUN mkdir -p /app/models \
    && cd /app/models \
    && python -c "from ultralytics import YOLO; YOLO('yolo11n.pt')" \
    && test -f /app/models/yolo11n.pt

COPY node ./node

RUN useradd --create-home app && mkdir -p /app/data && chown -R app:app /app/data /app/models
USER app

ENV YOLO_WEIGHTS=/app/models/yolo11n.pt

CMD ["python", "-m", "node"]
