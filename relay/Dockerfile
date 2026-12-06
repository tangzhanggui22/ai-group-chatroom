# 糖糖中转服务 · Koyeb 部署
# 零依赖（Python 标准库），Koyeb 免费 Nano 实例就能跑。
# Koyeb 会自动注入 $PORT；TANGTANG_RELAY_KEY 必须在 Koyeb 控制台里
# 设为 Secret 环境变量（不要写进这个文件、不要提交到 Git）。
FROM python:3.12-slim
WORKDIR /app
COPY relay.py .
ENV TANGTANG_HOST=0.0.0.0
CMD ["sh", "-c", "TANGTANG_PORT=${PORT:-8000} exec python relay.py"]
