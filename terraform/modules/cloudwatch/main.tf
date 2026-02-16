resource "aws_cloudwatch_dashboard" "main" {
  dashboard_name = "${var.prefix}-dashboard"
  
  dashboard_body = jsonencode({
    widgets = [
      {
        type = "metric"
        properties = {
          metrics = [
            ["BestExecution", "EffectiveSpreadBps", { stat = "Average" }]
          ]
          period = 300
          stat   = "Average"
          region = var.region
          title  = "Average Effective Spread (bps)"
          yAxis = {
            left = {
              min = 0
            }
          }
        }
      },
      {
        type = "metric"
        properties = {
          metrics = [
            ["BestExecution", "PriceImprovementRate", { stat = "Average" }]
          ]
          period = 300
          stat   = "Average"
          region = var.region
          title  = "Price Improvement Rate"
          yAxis = {
            left = {
              min = 0
              max = 1
            }
          }
        }
      },
      {
        type = "metric"
        properties = {
          metrics = [
            ["BestExecution", "FillCount", { stat = "Sum" }]
          ]
          period = 300
          stat   = "Sum"
          region = var.region
          title  = "Fill Count"
        }
      },
      {
        type = "log"
        properties = {
          query   = "SOURCE '/aws/emr-serverless/applications/${var.emr_application_id}' | fields @timestamp, @message | filter @message like /ERROR/ | sort @timestamp desc | limit 20"
          region  = var.region
          title   = "EMR Errors"
        }
      }
    ]
  })
}

# Metric alarms
resource "aws_cloudwatch_metric_alarm" "high_effective_spread" {
  alarm_name          = "${var.prefix}-high-effective-spread"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  metric_name         = "EffectiveSpreadBps"
  namespace           = "BestExecution"
  period              = 300
  statistic           = "Average"
  threshold           = 5.0
  alarm_description   = "Alert when effective spread exceeds 5 bps"
  treat_missing_data  = "notBreaching"
  
  tags = {
    Name = "${var.prefix}-high-effective-spread-alarm"
  }
}

resource "aws_cloudwatch_metric_alarm" "low_price_improvement" {
  alarm_name          = "${var.prefix}-low-price-improvement"
  comparison_operator = "LessThanThreshold"
  evaluation_periods  = 2
  metric_name         = "PriceImprovementRate"
  namespace           = "BestExecution"
  period              = 300
  statistic           = "Average"
  threshold           = 0.30
  alarm_description   = "Alert when price improvement rate falls below 30%"
  treat_missing_data  = "notBreaching"
  
  tags = {
    Name = "${var.prefix}-low-price-improvement-alarm"
  }
}
