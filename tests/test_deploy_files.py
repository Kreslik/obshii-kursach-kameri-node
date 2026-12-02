"""Проверка, что файлы развёртывания согласованы между собой и с кодом:
compose сборочной машины, compose подстанции, .env.example и config.py.
Запуск из корня проекта: python tests/test_deploy_files.py   (нужен PyYAML: pip install pyyaml)"""
import os
import re
import sys

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def read(*parts):
    with open(os.path.join(ROOT, *parts), encoding="utf-8") as f:
        return f.read()


dev_text, sub_text = read("docker-compose.yml"), read("substation", "docker-compose.yml")
dev, sub = yaml.safe_load(dev_text), yaml.safe_load(sub_text)
sub_env_example, dev_env_example = read("substation", ".env.example"), read(".env.example")
config_src = read("node", "config.py")

dev_node, sub_node = dev["services"]["node"], sub["services"]["node"]

# 1. сборочная: есть build и версионный тег; подстанция: сборки нет, образ с обязательной версией
assert dev_node["build"] == "." and dev_node["image"] == "substation-node"
assert "build" not in sub_node and sub_node["image"] == "substation-node", "версий образа нет: имя без тега"
assert set(sub["services"]) == {"node"}, "в compose подстанции не должно быть тестового стенда"
assert sub["name"] == "substation"
print("OK 1: сборочный compose собирает и тегирует образ, compose подстанции только запускает готовый")

# 2. у обоих узлов одинаковый набор переменных окружения, и каждую читает код
dev_env, sub_env = set(dev_node["environment"]), set(sub_node["environment"])
assert dev_env == sub_env, f"расхождение: {dev_env ^ sub_env}"
for name in sub_env:
    assert name in config_src, f"{name} не читается в node/config.py"
print(f"OK 2: {len(sub_env)} переменных одинаковы в обоих compose и читаются в config.py")

# 3. настройки с умолчаниями совпадают между compose подстанции и config.py
cfg_defaults = dict(re.findall(r'e\("([A-Z_]+)", "([^"]*)"\)', config_src))
compose_defaults = dict(re.findall(r"\$\{([A-Z_]+):-([^}]*)\}", sub_text))
skip = {"YOLO_WEIGHTS", "KAFKA_CONFIG_JSON"}   # путь веса в образе другой; пустое значение
for name, value in compose_defaults.items():
    if name in cfg_defaults and name not in skip:
        assert value == cfg_defaults[name], f"{name}: compose {value!r}, config.py {cfg_defaults[name]!r}"
print("OK 3: значения по умолчанию в compose подстанции совпадают с config.py")

# 4. .env подстанции: обязательные переменные (":?") есть и пустые/для заполнения; все переменные compose описаны
required = set(re.findall(r"\$\{([A-Z_]+):\?", sub_text))
documented = set(re.findall(r"^#?\s*([A-Z_]+)=", sub_env_example, flags=re.M))
referenced = set(re.findall(r"\$\{([A-Z_]+)[:?-]", sub_text))
assert required == {"NODE_ID", "KAFKA_BOOTSTRAP_SERVERS", "CENTER_MINIO_ENDPOINT",
                    "CENTER_MINIO_ACCESS_KEY", "CENTER_MINIO_SECRET_KEY"}, required
active = set(re.findall(r"^([A-Z_]+)=", sub_env_example, flags=re.M))
assert required <= active, f"обязательные переменные должны быть в .env.example: {required - active}"
assert referenced <= documented, f"не описаны в .env.example: {referenced - documented}"
for name in required:   # шаблон не должен содержать готовых значений, которые можно забыть заменить
    assert re.search(rf"^{name}=\s*$", sub_env_example, flags=re.M), f"{name} в шаблоне должна быть пустой"
print("OK 4: все переменные compose описаны в substation/.env.example, обязательные оставлены пустыми")

# 5. значения в .env.example (подстанция) совпадают с умолчаниями config.py
for name, value in re.findall(r"^([A-Z_]+)=(.*)$", sub_env_example, flags=re.M):
    if name in cfg_defaults and name not in skip and name not in required and value != cfg_defaults[name]:
        raise AssertionError(f"substation/.env.example: {name}={value!r}, а в config.py {cfg_defaults[name]!r}")
print("OK 5: substation/.env.example совпадает с config.py")

# 6. у сборочной машины все переменные compose описаны в .env.example
dev_refs = set(re.findall(r"\$\{([A-Z_]+)[:?-]", dev_text))
dev_documented = set(re.findall(r"^#?\s*([A-Z_]+)=", dev_env_example, flags=re.M))
assert dev_refs <= dev_documented, f"не описаны в корневом .env.example: {dev_refs - dev_documented}"
print("OK 6: корневой .env.example описывает все переменные сборочного compose")

# 7. журнал Docker ограничен в обоих файлах
for node in (dev_node, sub_node):
    assert node["logging"]["options"]["max-size"] and node["logging"]["options"]["max-file"]
print("OK 7: размер журнала Docker ограничен")
print("\nФАЙЛЫ РАЗВЁРТЫВАНИЯ: ВСЕ ПРОВЕРКИ ПРОЙДЕНЫ")
