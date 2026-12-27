package storage

import (
	"database/sql"

	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/store/memory"
	mysqlstore "github.com/muxi-Infra/MAgent/pkg/session/store/mysql"
)

type sessionStoreProvider struct {
	persistent *mysqlstore.Factory
}

// NewSessionStoreProvider 与平台表共享持久化连接池，每个无痕 Run 独享内存工厂。
func NewSessionStoreProvider(db *sql.DB) (SessionStoreProvider, error) {
	if db == nil {
		return nil, ErrInvalidInput
	}
	factory, err := mysqlstore.NewFactory(db)
	if err != nil {
		return nil, err
	}
	return sessionStoreProvider{persistent: factory}, nil
}

func (p sessionStoreProvider) ForRun(ephemeral bool) store.Factory {
	if ephemeral {
		return memory.NewFactory()
	}
	return p.persistent
}
