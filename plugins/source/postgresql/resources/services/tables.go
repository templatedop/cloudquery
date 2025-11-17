package services

import (
	"context"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/cloudquery/cloudquery/plugins/source/postgresql/v1/client"
	"github.com/cloudquery/plugin-sdk/v4/schema"
)

// CreateTableFromInfo creates a schema.Table from discovered table information
func CreateTableFromInfo(tableInfo client.TableInfo, dbClient *client.Client) *schema.Table {
	columns := make([]schema.Column, 0, len(tableInfo.Columns))

	for _, colInfo := range tableInfo.Columns {
		col := schema.Column{
			Name:        colInfo.Name,
			Description: fmt.Sprintf("%s column from %s", colInfo.Name, tableInfo.FullName()),
			Type:        mapPostgreSQLTypeToArrow(colInfo.DataType),
			Resolver:    schema.PathResolver(colInfo.Name),
		}
		columns = append(columns, col)
	}

	return &schema.Table{
		Name:        tableInfo.FullName(),
		Description: fmt.Sprintf("Table %s from PostgreSQL database", tableInfo.FullName()),
		Resolver:    createTableResolver(tableInfo, dbClient),
		Columns:     columns,
	}
}

// createTableResolver creates a resolver function for a specific table
func createTableResolver(tableInfo client.TableInfo, dbClient *client.Client) schema.TableResolver {
	return func(ctx context.Context, meta schema.ClientMeta, parent *schema.Resource, res chan<- any) error {
		cl := meta.(*client.Client)
		return cl.FetchTableData(ctx, tableInfo, res)
	}
}

// mapPostgreSQLTypeToArrow maps PostgreSQL data types to Apache Arrow types
func mapPostgreSQLTypeToArrow(pgType string) arrow.DataType {
	switch pgType {
	// Integer types
	case "smallint", "int2":
		return arrow.PrimitiveTypes.Int16
	case "integer", "int", "int4":
		return arrow.PrimitiveTypes.Int32
	case "bigint", "int8":
		return arrow.PrimitiveTypes.Int64

	// Floating point types
	case "real", "float4":
		return arrow.PrimitiveTypes.Float32
	case "double precision", "float8":
		return arrow.PrimitiveTypes.Float64

	// Decimal/Numeric - map to float64 for simplicity
	case "numeric", "decimal":
		return arrow.PrimitiveTypes.Float64

	// String types
	case "character varying", "varchar", "character", "char", "text":
		return arrow.BinaryTypes.String

	// Boolean
	case "boolean", "bool":
		return arrow.FixedWidthTypes.Boolean

	// Date/Time types
	case "timestamp", "timestamp without time zone":
		return arrow.FixedWidthTypes.Timestamp_us
	case "timestamp with time zone", "timestamptz":
		return arrow.FixedWidthTypes.Timestamp_us
	case "date":
		return arrow.FixedWidthTypes.Date32
	case "time", "time without time zone":
		return arrow.FixedWidthTypes.Time64us
	case "time with time zone", "timetz":
		return arrow.FixedWidthTypes.Time64us

	// Interval
	case "interval":
		return arrow.FixedWidthTypes.Duration_us

	// Binary types
	case "bytea":
		return arrow.BinaryTypes.Binary

	// UUID
	case "uuid":
		return arrow.BinaryTypes.String

	// JSON types
	case "json", "jsonb":
		return arrow.BinaryTypes.String

	// Array types - for simplicity, store as string
	case "ARRAY":
		return arrow.BinaryTypes.String

	// Money
	case "money":
		return arrow.PrimitiveTypes.Float64

	// Network address types
	case "inet", "cidr", "macaddr", "macaddr8":
		return arrow.BinaryTypes.String

	// Bit string types
	case "bit", "bit varying":
		return arrow.BinaryTypes.String

	// Text search types
	case "tsvector", "tsquery":
		return arrow.BinaryTypes.String

	// XML
	case "xml":
		return arrow.BinaryTypes.String

	// Geometric types
	case "point", "line", "lseg", "box", "path", "polygon", "circle":
		return arrow.BinaryTypes.String

	// Range types
	case "int4range", "int8range", "numrange", "tsrange", "tstzrange", "daterange":
		return arrow.BinaryTypes.String

	// Default to string for unknown types
	default:
		return arrow.BinaryTypes.String
	}
}
