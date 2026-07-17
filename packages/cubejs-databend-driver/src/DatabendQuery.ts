import { BaseFilter, BaseQuery } from '@cubejs-backend/schema-compiler';

class DatabendFilter extends BaseFilter {
  public castParameter() {
    if (this.measure || this.definition().type === 'number') {
      return 'CAST(? AS DOUBLE)';
    }
    if (this.definition().type === 'boolean') {
      return 'CAST(? AS BOOLEAN)';
    }
    return '?';
  }
}

export class DatabendQuery extends BaseQuery {
  public newFilter(filter: any): BaseFilter {
    return new DatabendFilter(this, filter);
  }

  public convertTz(field: string) {
    if (this.timezone.toUpperCase() === 'UTC') {
      return field;
    }
    return `CONVERT_TIMEZONE('${this.timezone}', ${field})`;
  }

  public timeGroupedColumn(granularity: string, dimension: string) {
    return `DATE_TRUNC(${granularity.toUpperCase()}, ${dimension})`;
  }

  public timeStampCast(value: string) {
    return `TO_TIMESTAMP(${value})`;
  }

  public dateTimeCast(value: string) {
    return `TO_TIMESTAMP(${value})`;
  }

  public nowTimestampSql() {
    return 'NOW()';
  }

  public unixTimestampSql() {
    return `TO_UNIX_TIMESTAMP(${this.nowTimestampSql()})`;
  }

  public countDistinctApprox(sql: string) {
    return `APPROX_COUNT_DISTINCT(${sql})`;
  }

  public sqlTemplates() {
    const templates = super.sqlTemplates();
    templates.functions.DATETRUNC = 'DATE_TRUNC({{ args_concat }})';
    templates.functions.CURRENTDATE = 'CURRENT_DATE';
    templates.functions.NOW = 'NOW()';
    templates.functions.UTCTIMESTAMP = 'NOW()';
    templates.functions.CHARACTERLENGTH = 'LENGTH({{ args[0] }})';
    templates.expressions.timestamp_literal = 'TO_TIMESTAMP(\'{{ value }}\')';
    return templates;
  }
}
