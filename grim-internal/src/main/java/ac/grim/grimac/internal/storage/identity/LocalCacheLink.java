package ac.grim.grimac.internal.storage.identity;

import ac.grim.grimac.api.storage.DataStore;
import ac.grim.grimac.api.storage.category.BuiltinStores;
import ac.grim.grimac.api.storage.identity.NameResolverLink;
import ac.grim.grimac.api.storage.model.PlayerIdentity;
import org.jetbrains.annotations.ApiStatus;

import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletionStage;

/**
 * Name-resolver link backed by {@link BuiltinStores#PLAYER_IDENTITIES}.
 */
@ApiStatus.Internal
public final class LocalCacheLink implements NameResolverLink {

    public static final String ID = "local-cache";

    private final DataStore store;

    public LocalCacheLink(DataStore store) {
        this.store = store;
    }

    @Override
    public String id() {
        return ID;
    }

    @Override
    public CompletionStage<Optional<UUID>> resolveByName(String name) {
        return store.execute(BuiltinStores.PLAYER_IDENTITIES.findByIndex("by_name", name, null, 1))
                .thenApply(page -> page.items().isEmpty()
                        ? Optional.empty()
                        : Optional.of(page.items().get(0).uuid()));
    }

    @Override
    public CompletionStage<Optional<String>> resolveByUuid(UUID uuid) {
        return store.execute(BuiltinStores.PLAYER_IDENTITIES.getById(uuid))
                .thenApply(opt -> opt.map(PlayerIdentity::currentName));
    }
}
