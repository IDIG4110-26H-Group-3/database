-- =====================================================================
-- SMART HOUSE DIGITAL TWIN — CLOUD DEMO SEED
-- Runs after cloud_schema.sql (docker-entrypoint-initdb.d order: 01, 02)
-- =====================================================================
-- Seeds one demo house with rooms, sensor types and devices so a freshly
-- deployed cloud has a registry that the edge node can pull via
-- GET /v1/config (cloud -> edge device cache).
--
-- The edge node itself is NOT created here: the ingest-api registers it on
-- startup (EDGE_NODE_ID / EDGE_API_KEY from the environment) and claims all
-- not-yet-assigned devices, so both files stay independent of each other.
--
-- Fixed UUIDs are used on purpose so the demo data is reproducible and easy
-- to reference when debugging.
-- =====================================================================

INSERT INTO houses (house_id, name, timezone)
VALUES ('00000000-0000-0000-0000-000000000001', 'Demo House', 'Europe/Copenhagen')
ON CONFLICT (house_id) DO NOTHING;

INSERT INTO rooms (room_id, house_id, name, floor) VALUES
    ('00000000-0000-0000-0001-000000000001', '00000000-0000-0000-0000-000000000001', 'Living Room', 0),
    ('00000000-0000-0000-0001-000000000002', '00000000-0000-0000-0000-000000000001', 'Kitchen',     0),
    ('00000000-0000-0000-0001-000000000003', '00000000-0000-0000-0000-000000000001', 'Bedroom',     1)
ON CONFLICT (room_id) DO NOTHING;

INSERT INTO sensor_types (name, unit, value_kind, sample_interval_hint) VALUES
    ('temperature', '°C',  'numeric', INTERVAL '10 seconds'),
    ('humidity',    '%RH', 'numeric', INTERVAL '1 minute'),
    ('motion',       NULL,  'boolean', NULL),
    ('door',         NULL,  'boolean', NULL)
ON CONFLICT (name) DO NOTHING;

INSERT INTO devices (device_id, house_id, room_id, sensor_type_id, external_id, display_name) VALUES
    ('00000000-0000-0000-0002-000000000001', '00000000-0000-0000-0000-000000000001', '00000000-0000-0000-0001-000000000001', (SELECT sensor_type_id FROM sensor_types WHERE name = 'temperature'), 'livingroom-temperature', 'Living Room Temperature'),
    ('00000000-0000-0000-0002-000000000002', '00000000-0000-0000-0000-000000000001', '00000000-0000-0000-0001-000000000001', (SELECT sensor_type_id FROM sensor_types WHERE name = 'humidity'),    'livingroom-humidity',    'Living Room Humidity'),
    ('00000000-0000-0000-0002-000000000003', '00000000-0000-0000-0000-000000000001', '00000000-0000-0000-0001-000000000001', (SELECT sensor_type_id FROM sensor_types WHERE name = 'motion'),       'livingroom-motion',      'Living Room Motion'),
    ('00000000-0000-0000-0002-000000000004', '00000000-0000-0000-0000-000000000001', '00000000-0000-0000-0001-000000000002', (SELECT sensor_type_id FROM sensor_types WHERE name = 'temperature'), 'kitchen-temperature',   'Kitchen Temperature'),
    ('00000000-0000-0000-0002-000000000005', '00000000-0000-0000-0000-000000000001', '00000000-0000-0000-0001-000000000002', (SELECT sensor_type_id FROM sensor_types WHERE name = 'humidity'),    'kitchen-humidity',      'Kitchen Humidity'),
    ('00000000-0000-0000-0002-000000000006', '00000000-0000-0000-0000-000000000001', '00000000-0000-0000-0001-000000000002', (SELECT sensor_type_id FROM sensor_types WHERE name = 'door'),         'kitchen-door',          'Kitchen Door'),
    ('00000000-0000-0000-0002-000000000007', '00000000-0000-0000-0000-000000000001', '00000000-0000-0000-0001-000000000003', (SELECT sensor_type_id FROM sensor_types WHERE name = 'temperature'), 'bedroom-temperature',   'Bedroom Temperature'),
    ('00000000-0000-0000-0002-000000000008', '00000000-0000-0000-0000-000000000001', '00000000-0000-0000-0001-000000000003', (SELECT sensor_type_id FROM sensor_types WHERE name = 'humidity'),    'bedroom-humidity',      'Bedroom Humidity')
ON CONFLICT (device_id) DO NOTHING;
