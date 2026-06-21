#!/bin/bash
# =============================================================================
# 一键导出 MySQL → 管道符分隔 (避免数字千分位逗号冲突)
# 用法: bash export_for_powerbi.sh
# 输出: /root/powerbi_data/
# =============================================================================
set -e

export MYSQL_PWD='123456'
OUTDIR="/root/powerbi_data"
mkdir -p "$OUTDIR"

TABLES=(
  ads_kpi_overview
  ads_funnel
  ads_item_top_sales
  ads_category_top
  ads_hourly_heatmap
  ads_weekday_analysis
  dws_user_tier_summary
)

for table in "${TABLES[@]}"; do
  echo "导出 $table ..."
  OUTFILE="$OUTDIR/${table}.txt"

  # 1) 写表头 (管道符分隔)
  mysql -uroot -N -B ecommerce_dw -e "
    SELECT GROUP_CONCAT(COLUMN_NAME ORDER BY ORDINAL_POSITION SEPARATOR '|')
    FROM INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA='ecommerce_dw' AND TABLE_NAME='$table'
  " > "$OUTFILE"

  # 2) 追加数据 (MySQL -B 默认 tab 分隔 → sed 转管道符)
  mysql -uroot -N -B ecommerce_dw -e "SELECT * FROM $table" \
    | sed 's/\t/|/g;s/\r//g' >> "$OUTFILE"

  echo "   -> $OUTFILE ($(wc -l < "$OUTFILE") 行)"
done

echo ""
echo "全部完成! 输出目录: $OUTDIR"
ls -lh "$OUTDIR"
echo ""
echo "Power BI 导入: 获取数据 → 文本/CSV → 选文件 → 分隔符填 |"
