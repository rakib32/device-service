DROP TABLE IF EXISTS device_state_outbox;
DROP TRIGGER IF EXISTS devices_before_update ON devices;
DROP FUNCTION IF EXISTS devices_before_update();
DROP TABLE IF EXISTS devices;
DROP TYPE IF EXISTS device_state;
