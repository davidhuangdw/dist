package node

// Registry manages ref-counted singleton services and their scoped cleanup hooks.
type Registry struct {
	active   string
	services map[string]any
	refs     map[string]int
	cleanups map[string][]func()
}

// NewRegistry creates an empty Registry.
func NewRegistry() Registry {
	return Registry{
		services: make(map[string]any),
		refs:     make(map[string]int),
		cleanups: make(map[string][]func()),
	}
}

// Use returns a ref-counted singleton under key, scoping registrations inside create to key.
func (reg *Registry) Use[T any](key string, create func() T) T {
	reg.refs[key]++
	if v, ok := reg.services[key]; ok {
		return v.(T)
	}
	prev := reg.active
	reg.active = key
	defer func() { reg.active = prev }()

	v := create()
	reg.services[key] = v
	return v
}

// Unuse decrements key's ref count and runs its cleanup hooks at zero.
func (reg *Registry) Unuse(key string) {
	if _, ok := reg.refs[key]; !ok {
		return
	}
	if reg.refs[key]--; reg.refs[key] > 0 {
		return
	}
	delete(reg.refs, key)
	delete(reg.services, key)
	for _, fn := range reg.cleanups[key] {
		fn()
	}
	delete(reg.cleanups, key)
}

func (reg *Registry) onRelease(key string, fn func()) {
	reg.cleanups[key] = append(reg.cleanups[key], fn)
}
