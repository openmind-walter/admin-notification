# Admin Notification

This project is made with the intention to provide notification based responses from things like database.

## How to Setup

1. **Clone the repository**:

    ```bash
    git clone git@github.com:multimatrixlimited/admin-notification.git
    cd admin-notification
    ```

2. **Set up the environment variables**:

    - Copy `.env.example` to `.env` and update the values as necessary.

3. **Install dependencies**:

    ```bash
    npm i
    ```

4. **Run Docker containers**:

    - Start the required services (PostgreSQL and Redis) using the provided `compose.yml`:
        ```bash
        docker-compose up -d --build
        ```

5. **Start the application locally**:

    ```bash
    npm run start:dev
    ```

6. **Access the application**:
    - Access the backend application on port 3000(default)
