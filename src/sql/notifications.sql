-- Description: This file contains the SQL queries to create the notifications table and the necessary functions and triggers to notify new notifications.
-- CREATE DATABASE admin_notifications;

-- Create a table to store notifications
CREATE TABLE notifications (
    id SERIAL PRIMARY KEY,
    payload TEXT NOT NULL,
    user_id INT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create a function to notify new notifications
CREATE OR REPLACE FUNCTION notify_profit_and_loss() RETURNS trigger AS $$
BEGIN
  PERFORM pg_notify('profit_and_loss', row_to_json(NEW)::text);
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Create a trigger to notify new notifications
CREATE OR REPLACE TRIGGER trigger_notify_profit_and_loss
AFTER INSERT ON notifications
FOR EACH ROW
EXECUTE FUNCTION notify_profit_and_loss();

-- Insert a notification
INSERT INTO notifications (user_id, payload) VALUES (1,'Your notification message');
