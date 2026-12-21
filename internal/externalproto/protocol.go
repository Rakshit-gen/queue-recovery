package externalproto

const Version = 1

// Request is sent as one JSON document on stdin. The worker writes "ready"
// after the requested checkpoint (first process) or after polling for recovery
// (replacement process), then waits for the controller to stop it.
type Request struct {
	Version        int    `json:"version"`
	RedisSocket    string `json:"redis_socket"`
	Stream         string `json:"stream"`
	Group          string `json:"group"`
	Consumer       string `json:"consumer"`
	PostgresSocket string `json:"postgres_socket"`
	PostgresPort   int    `json:"postgres_port"`
	PostgresUser   string `json:"postgres_user"`
	Database       string `json:"database"`
	RunID          string `json:"run_id"`
	LeaseMS        int    `json:"lease_ms"`
	PollMS         int    `json:"poll_ms"`
	PauseBetween   bool   `json:"pause_between_effect_and_ack"`
	AckFirst       bool   `json:"ack_first_negative_control"`
}

const Schema = `
CREATE TABLE delivery_attempts (
  sequence bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  run_id text NOT NULL,
  job_id bigint NOT NULL,
  consumer text NOT NULL
);
CREATE TABLE effects (
  run_id text NOT NULL,
  job_id bigint NOT NULL,
  PRIMARY KEY (run_id, job_id)
);
`
