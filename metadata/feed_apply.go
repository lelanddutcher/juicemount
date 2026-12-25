package metadata

// ApplyEvent applies one event of the change feed to the mirror, as the
// subscription does (applyEvent). For the tests of the packages that hang on the
// mirror's hooks: they must see the calls that the feed makes, in its order.
func (rc *RedisClient) ApplyEvent(evt MetadataEvent) { rc.applyEvent(evt) }
