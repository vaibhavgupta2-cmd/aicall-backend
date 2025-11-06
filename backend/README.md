# AI Call

## Project Setup

To run the project locally, you need to have the following installed:

- Python 3.10
- poetry
- Docker Compose
- make
- ngrok

After installing the above dependencies, you can run the following command to start the project:

Install the following dev dependencies if you are using Debian based OS.

```bash
sudo apt install libffi-dev libsqlite3-dev libreadline-dev libbz2-dev libportaudio2 make
```

To install poetry, run the following command:

```bash
pip install poetry
```

First, copy the `.env.example` file to a new file named `.env` by running the following command:

```bash
cp .env.example .env
```

Then, fill in the values in the `.env` file with the appropriate values.

After that, add a file named `service-account.json` to the root directory of this project. This file should contain the service account key for the firebase project. This file is used to authenticate the backend with the firebase project.

After installing poetry, you have to run the following commands:

```bash
cd backend
make # to install the dependencies and create the virtual environment
```

Now you can run the project backend locally by running the following command:

```bash
make dev
```

if you want to run the project backend in production mode, run the following command:

```bash
make prod
```

Now you have to start ngrok to expose the backend to the internet. Do this in another terminal. To do this, run the following command:

```bash
make ngrok
```

After running the above command, you will see a URL that you can use to access the backend from the internet.

Now you have to run redis server. You can either run redis locally or use the docker-compose file to run redis. To run using docker compose, run the following command:

```bash
make redis
```


## Contributing

To contribute to this project, you need to follow the following steps:

1. Fork this repository
2. Clone the forked repository to your local machine
3. Create a new branch for your feature
4. Make your changes
5. Push your changes to your forked repository
6. Create a pull request to this repository
