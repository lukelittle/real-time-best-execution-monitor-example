variable "region" {
  description = "AWS region"
  type        = string
  default     = "us-east-1"
}

variable "prefix" {
  description = "Prefix for all resource names"
  type        = string
  default     = "bestex"
}

variable "environment" {
  description = "Environment name"
  type        = string
  default     = "dev"
}

variable "vpc_cidr" {
  description = "CIDR block for VPC"
  type        = string
  default     = "10.0.0.0/16"
}

variable "azs" {
  description = "Availability zones"
  type        = list(string)
  default     = ["us-east-1a", "us-east-1b"]
}

variable "low_cost_mode" {
  description = "Enable low-cost mode (no NAT Gateway)"
  type        = bool
  default     = true
}

variable "routing_mode" {
  description = "Order routing mode: 'best' or 'bad'"
  type        = string
  default     = "best"
  
  validation {
    condition     = contains(["best", "bad"], var.routing_mode)
    error_message = "routing_mode must be 'best' or 'bad'"
  }
}

variable "realized_spread_horizon_seconds" {
  description = "Time horizon for realized spread calculation (seconds)"
  type        = number
  default     = 5
}

variable "alert_threshold_effective_spread_bps" {
  description = "Alert threshold for effective spread (basis points)"
  type        = number
  default     = 5.0
}

variable "alert_threshold_price_improvement_rate" {
  description = "Alert threshold for price improvement rate (0-1)"
  type        = number
  default     = 0.30
}

variable "symbols" {
  description = "List of symbols to generate data for"
  type        = list(string)
  default     = ["AAPL", "MSFT", "GOOGL", "AMZN", "TSLA", "NVDA", "META", "JPM", "V", "WMT"]
}

variable "venues" {
  description = "List of trading venues"
  type        = list(string)
  default     = ["XNAS", "XNYS", "BATS", "EDGX", "IEX"]
}
