package agent

import "fmt"

// invoke 运行一段回调，并将其返回或 panic 的错误归类为 RunError。
func invoke[T any](kind RunErrorKind, fn func() (T, error)) (value T, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = panicCause(p)
		}
		if err != nil {
			err = &RunError{Kind: kind, Cause: err}
		}
	}()
	return fn()
}

func panicCause(p any) error {
	if err, ok := p.(error); ok {
		return err
	}
	return fmt.Errorf("panic: %v", p)
}
