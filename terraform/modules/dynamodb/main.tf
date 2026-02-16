resource "aws_dynamodb_table" "summaries" {
  name           = "${var.prefix}-summaries"
  billing_mode   = "PAY_PER_REQUEST"
  hash_key       = "pk"
  range_key      = "sk"
  
  attribute {
    name = "pk"
    type = "S"
  }
  
  attribute {
    name = "sk"
    type = "N"
  }
  
  attribute {
    name = "symbol"
    type = "S"
  }
  
  attribute {
    name = "window_start"
    type = "N"
  }
  
  global_secondary_index {
    name            = "symbol-index"
    hash_key        = "symbol"
    range_key       = "window_start"
    projection_type = "ALL"
  }
  
  ttl {
    attribute_name = "ttl"
    enabled        = true
  }
  
  point_in_time_recovery {
    enabled = true
  }
  
  server_side_encryption {
    enabled = true
  }
  
  tags = {
    Name = "${var.prefix}-summaries-table"
  }
}
