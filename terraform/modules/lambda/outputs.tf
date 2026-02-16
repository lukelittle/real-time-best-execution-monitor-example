output "quote_generator_arn" {
  description = "Quote generator Lambda ARN"
  value       = aws_lambda_function.quote_generator.arn
}

output "order_generator_arn" {
  description = "Order generator Lambda ARN"
  value       = aws_lambda_function.order_generator.arn
}

output "fill_generator_arn" {
  description = "Fill generator Lambda ARN"
  value       = aws_lambda_function.fill_generator.arn
}

output "control_lambda_arn" {
  description = "Control Lambda ARN"
  value       = aws_lambda_function.control.arn
}

output "control_lambda_name" {
  description = "Control Lambda name"
  value       = aws_lambda_function.control.function_name
}
