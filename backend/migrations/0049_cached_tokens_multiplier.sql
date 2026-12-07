alter table runtime_settings
    add column cached_tokens_multiplier_bps bigint not null default 10000
        check (cached_tokens_multiplier_bps between 0 and 10000);
