FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /workspace

COPY starter/ /workspace/

CMD ["python3", "-m", "unittest", "-v", "test_base.py"]
