FROM python:3.12-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /opt/marlwindow
COPY marlwindow marlwindow
COPY web web
COPY examples examples
RUN python -m marlwindow.demo --out /opt/restore-sample
USER 65534:65534
EXPOSE 8063
CMD ["python", "-m", "marlwindow", "--bind", "0.0.0.0", "--archive", "/opt/restore-sample"]
