variable "region" {
  description = "AWS region"
  type        = string
  default     = "ap-south-1"
}

variable "project" {
  description = "Name prefix for all resources"
  type        = string
  default     = "agentic-dpb"
}

variable "trips_columns" {
  description = "Columns of the curated trips table (name => Athena type). Keep in sync with specs/approved/trips.json."
  type        = map(string)
  default = {
    trip_id          = "string"
    vendor           = "string"
    pickup_datetime  = "timestamp"
    dropoff_datetime = "timestamp"
    passenger_count  = "bigint"
    trip_distance    = "double"
    fare_amount      = "double"
    payment_type     = "string"
  }
}
