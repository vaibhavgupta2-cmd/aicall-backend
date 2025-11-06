FROM python:3.10-slim-bullseye

# get portaudio and ffmpeg
RUN apt-get update -y  
RUN apt-get -y upgrade \
        && apt-get install libportaudio2 \
          libportaudiocpp0 \
          portaudio19-dev \
          libasound-dev \
          libsndfile1-dev \
          gcc \
          g++ \
          ffmpeg \
          redis-server -y --no-install-recommends
RUN apt-get clean && \
        rm -rf /var/lib/apt/lists/*

WORKDIR /code
COPY ./backend /code
RUN pip install --no-cache-dir --upgrade poetry
RUN poetry config virtualenvs.create false
RUN poetry lock
RUN poetry install --no-interaction --no-ansi --no-root


CMD redis-server --daemonize yes && uvicorn main:app --host 0.0.0.0 --port 3000

