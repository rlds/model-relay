// Command modelrelay-schema 用高权限 MySQL 账号创建/升级 relay schema。
// 应用进程不做 DDL；部署时单独执行此命令（单机版使用 SQLite 自动迁移，不需要本命令）。
//
// 用法：
//
//	# 建表/升级（幂等，多实例用 GET_LOCK 串行）
//	go run ./cmd/modelrelay-schema -dsn 'user:pass@tcp(host:3306)/db?charset=utf8mb4'
//
//	# 只做版本检查
//	go run ./cmd/modelrelay-schema -dsn '...' -check
//
//	# 只输出 DDL/DML 交给 mysqlcli 执行
//	go run ./cmd/modelrelay-schema -print-sql
//	go run ./cmd/modelrelay-schema -print-dml
package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"os"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"github.com/rlds/model-relay/schema"
)

func main() {
	dsn := flag.String("dsn", os.Getenv("MODEL_RELAY_MYSQL_DSN"), "MySQL DSN, e.g. user:pass@tcp(host:3306)/db?charset=utf8mb4")
	checkOnly := flag.Bool("check", false, "只检查 schema 版本/表是否齐全，不执行 DDL")
	printSQL := flag.Bool("print-sql", false, "只输出 MySQL schema DDL（供 mysqlcli -f 使用）")
	printDML := flag.Bool("print-dml", false, "只输出 schema 版本 DML（建表后执行）")
	flag.Parse()
	if *printSQL {
		for _, stmt := range schema.DDL {
			fmt.Println(stmt, ";")
		}
		return
	}
	if *printDML {
		fmt.Printf("INSERT INTO model_relay_schema_meta (`key`, value) VALUES ('schema_version', '%s') ON DUPLICATE KEY UPDATE value='%s';\n", schema.Version, schema.Version)
		return
	}
	if *dsn == "" {
		fmt.Fprintln(os.Stderr, "missing -dsn or MODEL_RELAY_MYSQL_DSN")
		os.Exit(2)
	}
	db, err := sql.Open("mysql", *dsn)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open mysql: %v\n", err)
		os.Exit(1)
	}
	defer db.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if *checkOnly {
		if err := schema.Check(ctx, db); err != nil {
			fmt.Fprintf(os.Stderr, "check model relay schema: %v\n", err)
			os.Exit(1)
		}
		v, _ := schema.CurrentVersion(ctx, db)
		fmt.Printf("model relay schema ok (version=%s)\n", v)
		return
	}
	if err := schema.Migrate(ctx, db); err != nil {
		fmt.Fprintf(os.Stderr, "migrate model relay schema: %v\n", err)
		os.Exit(1)
	}
	v, _ := schema.CurrentVersion(ctx, db)
	fmt.Printf("model relay schema ready (version=%s)\n", v)
}
