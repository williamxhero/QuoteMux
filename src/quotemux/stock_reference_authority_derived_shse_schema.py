"""Explicit additive SHSE expansion of the installed v2 shared authority schema.

The host owns this cursor/transaction. No automatic v1/v2 migration is invoked.
A finite immutable fingerprint detects unsupported later shared-guard narrowing;
privileged direct DDL is detected, not universally prevented.
"""
from __future__ import annotations

from typing import Any
from psycopg.pq import TransactionStatus
from quotemux.stock_reference_authority import StockReferenceMigrationError

_DERIVED_HELPERS = r"""
create or replace function audit.validate_derived_shse_input(n jsonb)
returns void language plpgsql as $$
declare d jsonb:=n->'details'; p audit.stock_authority_input%rowtype; h jsonb;
begin
  if not coalesce(
    n->>'provider'='derived_stock_reference'
    and n->>'format_version'='markethub-stock-authority-bundle-derived-shse-v1'
    and n->>'contract_version'='derived-shse-accepted-history-v1'
    and n->'scope'='{"exchanges":["SHSE"],"security_type":"A_SHARE","lifecycle":["L","P","D"]}'::jsonb
    and n->>'request_status'='accepted' and (n->>'candidate_count')::int>0
    and jsonb_typeof(d)='object' and (select count(*) from jsonb_object_keys(d))=16
    and d ?& array['format_version','provider','contract_version','scope','selection_policy','source_anchor_policy','evidence_locator_policy','source_refreshed_at','fresh_through','membership_fresh_through','children','items','directory_date_inequalities','content_sha256','input_id','bundle_sha256']
    and d->>'format_version'=n->>'format_version' and d->>'provider'=n->>'provider'
    and d->>'contract_version'=n->>'contract_version' and d->'scope'=n->'scope'
    and d->>'selection_policy'='official_membership_retained_accepted_historical_catalog_dates'
    and d->>'source_anchor_policy'='oldest_selected_owned_identity_observation'
    and d->>'evidence_locator_policy'='descriptive_only_hash_bound_inputs_and_host_authenticated_parent'
    and d->>'input_id'=n->>'input_id' and d->>'content_sha256'=n->>'content_sha256'
    and d->>'bundle_sha256' ~ '^[0-9a-f]{64}$'
    and (d->>'source_refreshed_at')::timestamptz=(n->>'source_refreshed_at')::timestamptz
    and d->>'fresh_through'=n->>'fresh_through'
    and jsonb_typeof(d->'membership_fresh_through')='string'
    and (d->>'membership_fresh_through')::date >= (d->>'fresh_through')::date
    and jsonb_typeof(d->'items')='array' and jsonb_array_length(d->'items')=(n->>'candidate_count')::int
    and jsonb_typeof(d->'directory_date_inequalities')='array'
    and jsonb_typeof(d->'children')='object'
    and d->'children' ?& array['accepted_parent','official_membership','issuer_event_bridge']
    and (select count(*) from jsonb_object_keys(d->'children'))=3
    and jsonb_typeof(d->'children'->'accepted_parent')='object'
    and jsonb_typeof(d->'children'->'official_membership')='object'
    and jsonb_typeof(d->'children'->'issuer_event_bridge')='object'
    and d->'children'->'official_membership'->>'provider'='exchange_official'
    and d->'children'->'official_membership'->>'format_version'='exchange-official-stock-authority-capture-v1'
    and d->'children'->'official_membership'->>'contract_version'='exchange-official-lifecycle-v1'
    and d->'children'->'official_membership'->>'fresh_through'=d->>'membership_fresh_through'
    and (d->'children'->'official_membership'->>'source_started_at_utc')::timestamptz >= (d->>'source_refreshed_at')::timestamptz
    and (d->'children'->'official_membership'->>'source_refreshed_at_utc')::timestamptz >= (d->'children'->'official_membership'->>'source_started_at_utc')::timestamptz
  ,false) then raise exception 'incomplete derived SHSE input contract'; end if;
  h:=d->'children'->'accepted_parent';
  select * into p from audit.stock_authority_input where input_id=h->>'input_id';
  if not found or not coalesce(p.provider='tushare' and p.request_status='accepted'
    and p.format_version is null and p.scope is null and p.contract_version is null and p.details is null
    and h ?& array['input_id','provider','format_version','contract_version','content_sha256','candidate_count','source_refreshed_at_utc','fresh_through']
    and h->>'provider'=p.provider and jsonb_typeof(h->'format_version')='null'
    and jsonb_typeof(h->'contract_version')='null' and h->>'content_sha256'=p.content_sha256
    and jsonb_typeof(h->'candidate_count')='number' and (h->>'candidate_count')::int=p.candidate_count
    and (h->>'source_refreshed_at_utc')::timestamptz=p.source_refreshed_at
    and h->>'fresh_through'=p.fresh_through::text and p.fresh_through::text=d->>'fresh_through'
    and p.source_refreshed_at=(d->>'source_refreshed_at')::timestamptz,false)
  then raise exception 'derived SHSE actual accepted historical parent mismatch'; end if;
end $$;

create or replace function audit.validate_derived_shse_child(kind text,n jsonb,p jsonb)
returns void language plpgsql as $$
declare d jsonb:=n->'details'; item jsonb; refs jsonb; r jsonb; f text; child jsonb;
  h audit.stock_authority_input_item%rowtype;
begin
  perform audit.validate_derived_shse_input(p);
  if kind='stock_authority_input_item' then
    if not coalesce(n->>'market'='SHSE' and n->>'industry'='' and n->>'area'=''
      and n->'owned_fields'='["code","delisted_date","list_status","listed_date","listing_board","market","name"]'::jsonb
      and jsonb_typeof(d)='object' and d ?& array['market','code','name','industry','area','listing_board','listed_date','delisted_date','list_status','owned_fields','field_sources','item_sha256','original_observations','episode_resolution']
      and d->'owned_fields'=n->'owned_fields' and d->>'market'=n->>'market'
      and d->>'code'=n->>'code' and d->>'name'=n->>'name'
      and d->>'industry'=n->>'industry' and d->>'area'=n->>'area'
      and d->>'listing_board'=n->>'listing_board' and d->>'listing_board'<>''
      and d->>'list_status'=n->>'list_status' and d->>'listed_date'=n->>'listed_date'
      and d->>'delisted_date'=coalesce(n->>'delisted_date','')
      and (n->>'listed_date')::date is not null
      and ((n->>'list_status'='D' and (n->>'delisted_date')::date >= (n->>'listed_date')::date)
        or (n->>'list_status' in ('L','P') and n->>'delisted_date' is null))
      and d->>'item_sha256' ~ '^[0-9a-f]{64}$'
      and jsonb_typeof(d->'original_observations')='object'
      and jsonb_typeof(d->'episode_resolution')='string'
      and jsonb_typeof(d->'field_sources')='object'
      and d->'field_sources' ?& array['code','delisted_date','list_status','listed_date','listing_board','market','name']
      and (select count(*) from jsonb_object_keys(d->'field_sources'))=7
      and exists(select 1 from jsonb_array_elements(p->'details'->'items') x where x=d),false)
    then raise exception 'incomplete derived SHSE item contract'; end if;
    select * into h from audit.stock_authority_input_item where input_id=p->'details'->'children'->'accepted_parent'->>'input_id' and market=n->>'market' and code=n->>'code';
    if not found or not coalesce(h.list_status=n->>'list_status' and h.listed_date::text=d->>'listed_date'
      and coalesce(h.delisted_date::text,'')=d->>'delisted_date',false)
    then raise exception 'derived SHSE historical item/value mismatch'; end if;
    for f,refs in select * from jsonb_each(d->'field_sources') loop
      if jsonb_typeof(refs) is distinct from 'array' or jsonb_array_length(refs)=0 then raise exception 'missing derived field reference'; end if;
      for r in select * from jsonb_array_elements(refs) loop
        child:=p->'details'->'children'->(r->>'child_key');
        if not coalesce(r ?& array['child_key','content_sha256','field','fresh_through','input_id','item_key','item_sha256','source_provider','source_refreshed_at_utc','value']
          and r->>'child_key' in ('accepted_parent','official_membership')
          and r->>'field'=f and r->>'value'=d->>f and jsonb_typeof(r->'value')='string'
          and r->'item_key'=jsonb_build_object('market',n->>'market','code',n->>'code')
          and r->>'item_sha256' ~ '^[0-9a-f]{64}$'
          and r->>'input_id'=child->>'input_id' and r->>'content_sha256'=child->>'content_sha256'
          and r->>'source_provider'=child->>'provider' and r->>'fresh_through'=child->>'fresh_through'
          and r->>'source_refreshed_at_utc'=child->>'source_refreshed_at_utc'
          and not (r ?| array['accepted','approved','root_review_approved'])
          and ((r->>'child_key'='accepted_parent' and jsonb_typeof(r->'native_row_index')='number'
            and (r->>'native_row_index')::int>=0 and r->>'native_row_sha256' ~ '^[0-9a-f]{64}$')
          or (r->>'child_key'='official_membership' and jsonb_typeof(r->'raw_row_reference')='object'
            and r->'raw_row_reference' ?& array['page_no','partition_id','raw_sha256','row_index']
            and jsonb_typeof(r->'raw_row_reference'->'page_no')='number'
            and jsonb_typeof(r->'raw_row_reference'->'row_index')='number'
            and (r->'raw_row_reference'->>'page_no')::int>0 and (r->'raw_row_reference'->>'row_index')::int>=0
            and r->'raw_row_reference'->>'raw_sha256' ~ '^[0-9a-f]{64}$'
            and (r->>'row_source_refreshed_at_utc')::timestamptz >= (child->>'source_started_at_utc')::timestamptz
            and (r->>'row_source_refreshed_at_utc')::timestamptz <= (child->>'source_refreshed_at_utc')::timestamptz)),false)
        then raise exception 'incomplete derived field reference/clock'; end if;
      end loop;
    end loop;
  elsif kind='stock_reference_reconciliation' then
    if not coalesce(n->>'provider'=p->>'provider' and n->>'format_version'=p->>'format_version'
      and n->>'contract_version'=p->>'contract_version' and n->'scope'=p->'scope'
      and n->>'input_sha256'=p->>'content_sha256' and n->>'fresh_through'=p->>'fresh_through'
      and (n->>'missing_count')::int=0 and (n->>'conflict_count')::int=0
      and d ?& array['format_version','scope','input_id','normalized_output_sha256','field_actions','effective_output','receipt']
      and d->>'format_version'='derived-shse-reconciliation-v1' and d->'scope'=p->'scope'
      and d->>'input_id'=p->>'input_id' and d->>'normalized_output_sha256'=n->>'normalized_output_sha256'
      and jsonb_typeof(d->'field_actions')='array' and jsonb_typeof(d->'effective_output')='object'
      and jsonb_typeof(d->'effective_output'->'rows')='array'
      and d->'effective_output'->'field_actions'=d->'field_actions'
      and d->'effective_output'->>'proposed_input_id'=p->>'input_id'
      and d->'effective_output'->'scope'=p->'scope'
      and jsonb_typeof(d->'receipt')='object'
      and d->'receipt' ?& array['format_version','run_key','transaction_result','tuple','scope','installed_release','installed_contract','calendar','source_identity','lineage','output','transaction']
      and d->'receipt'->>'format_version'='markethub-derived-shse-host-receipt-v1'
      and d->'receipt'->>'run_key'=n->>'run_key'
      and d->'receipt'->>'transaction_result'='committed'
      and d->'receipt'->'tuple'=jsonb_build_object('format_version',p->>'format_version','provider',p->>'provider','contract_version',p->>'contract_version')
      and d->'receipt'->'scope'=p->'scope'
      and jsonb_typeof(d->'receipt'->'installed_release')='object'
      and jsonb_typeof(d->'receipt'->'calendar'->'basis')='object'
      and d->'receipt'->'installed_contract'->>'derived_schema_version'='derived-shse-shared-schema-v1'
      and d->'receipt'->'installed_contract'->>'calendar_policy_version'='markethub-shse-completed-trading-day-v1'
      and d->'receipt'->'calendar'->>'basis_sha256' ~ '^[0-9a-f]{64}$'
      and d->'receipt'->'transaction'->>'transaction_sha256' ~ '^[0-9a-f]{64}$'
      and d->>'receipt_sha256' ~ '^[0-9a-f]{64}$'
      and d->'receipt'->'source_identity'->>'input_id'=p->>'input_id'
      and d->'receipt'->'source_identity'->>'content_sha256'=p->>'content_sha256'
      and d->'receipt'->'output'->>'normalized_output_sha256'=n->>'normalized_output_sha256'
      and (d->'receipt'->'calendar'->>'required_membership_fresh_through')::date <= (p->'details'->>'membership_fresh_through')::date
      and (d->'receipt'->'transaction'->>'validated_at_utc')::timestamptz >= (d->'receipt'->'transaction'->>'transaction_started_at_utc')::timestamptz,false)
    then raise exception 'incomplete derived reconciliation/receipt contract'; end if;
  else raise exception 'unknown derived child kind'; end if;
end $$;
"""

_BINDING_SQL = r"""
create table if not exists audit.stock_authority_derived_parent(
  input_id text primary key references audit.stock_authority_input(input_id),
  parent_input_id text not null references audit.stock_authority_input(input_id),
  unique(input_id,parent_input_id), check(input_id<>parent_input_id));
create table if not exists audit.stock_authority_derived_item_parent(
  input_id text not null, market text not null, code text not null,
  parent_input_id text not null, parent_market text not null, parent_code text not null,
  primary key(input_id,market,code), check(market='SHSE' and market=parent_market and code=parent_code),
  foreign key(input_id,market,code) references audit.stock_authority_input_item(input_id,market,code),
  foreign key(parent_input_id,parent_market,parent_code) references audit.stock_authority_input_item(input_id,market,code),
  foreign key(input_id,parent_input_id) references audit.stock_authority_derived_parent(input_id,parent_input_id));
create or replace function audit.validate_derived_shse_bindings()
returns trigger language plpgsql as $$
declare p audit.stock_authority_input%rowtype; expected text;
begin
  select * into p from audit.stock_authority_input where input_id=new.input_id;
  if p.provider='derived_stock_reference' then
    expected:=p.details->'children'->'accepted_parent'->>'input_id';
    if not exists(select 1 from audit.stock_authority_derived_parent b where b.input_id=p.input_id and b.parent_input_id=expected)
      or (select count(*) from audit.stock_authority_input_item where input_id=p.input_id)<>p.candidate_count
      or (select count(*) from audit.stock_authority_derived_item_parent where input_id=p.input_id and parent_input_id=expected)<>p.candidate_count
    then raise exception 'incomplete derived real historical parent/item FK binding'; end if;
  else raise exception 'derived binding requires exact derived parent'; end if;
  return new;
end $$;
create constraint trigger derived_shse_input_completeness after insert on audit.stock_authority_input
  deferrable initially deferred for each row when(new.provider='derived_stock_reference') execute function audit.validate_derived_shse_bindings();
create constraint trigger derived_shse_parent_completeness after insert on audit.stock_authority_derived_parent
  deferrable initially deferred for each row execute function audit.validate_derived_shse_bindings();
create constraint trigger derived_shse_item_completeness after insert on audit.stock_authority_derived_item_parent
  deferrable initially deferred for each row execute function audit.validate_derived_shse_bindings();
create trigger stock_authority_derived_parent_immutable before update or delete on audit.stock_authority_derived_parent
  for each row execute function audit.reject_stock_authority_audit_mutation();
create trigger stock_authority_derived_item_parent_immutable before update or delete on audit.stock_authority_derived_item_parent
  for each row execute function audit.reject_stock_authority_audit_mutation();
revoke insert,update,delete,truncate on audit.stock_authority_derived_parent,audit.stock_authority_derived_item_parent from public;
"""

_FINGERPRINT_SQL = r"""
create table audit.derived_shse_schema_guard(id boolean primary key default true check(id), fingerprints jsonb not null);
create or replace function audit.derived_shse_schema_fingerprints()
returns jsonb language sql stable as $$
 select jsonb_object_agg(key,value) from (
   select 'function:'||p.oid::regprocedure::text as key, md5(pg_get_functiondef(p.oid)) as value
   from pg_proc p join pg_namespace n on n.oid=p.pronamespace
   where (n.nspname='audit' and p.proname in ('validate_exchange_authority_record','validate_derived_shse_input','validate_derived_shse_child','validate_derived_shse_bindings','reject_stock_authority_audit_mutation','derived_shse_schema_fingerprints','assert_derived_shse_schema'))
      or (n.nspname='ref' and p.proname in ('validate_stock_authority_parent','enforce_stock_identity_transition'))
   union all select 'constraint:'||conrelid::regclass::text||':'||conname, md5(pg_get_constraintdef(oid))
   from pg_constraint where conrelid in ('audit.stock_authority_input'::regclass,'audit.stock_authority_input_item'::regclass,'audit.stock_reference_reconciliation'::regclass,'audit.stock_authority_derived_parent'::regclass,'audit.stock_authority_derived_item_parent'::regclass,'ref.stock'::regclass)
   union all select 'trigger:'||tgrelid::regclass::text||':'||tgname,md5(pg_get_triggerdef(oid))
   from pg_trigger where not tgisinternal and tgrelid in ('audit.stock_authority_input'::regclass,'audit.stock_authority_input_item'::regclass,'audit.stock_reference_reconciliation'::regclass,'audit.stock_authority_derived_parent'::regclass,'audit.stock_authority_derived_item_parent'::regclass,'ref.stock'::regclass,'audit.derived_shse_schema_guard'::regclass)
 ) definitions
$$;
create or replace function audit.assert_derived_shse_schema()
returns void language plpgsql as $$
begin
 if not exists(select 1 from audit.derived_shse_schema_guard where id and fingerprints=audit.derived_shse_schema_fingerprints())
 then raise exception 'derived SHSE shared schema guard drift; supported expand required'; end if;
end $$;
create trigger derived_shse_schema_guard_immutable before update or delete on audit.derived_shse_schema_guard
 for each row execute function audit.reject_stock_authority_audit_mutation();
insert into audit.derived_shse_schema_guard(id,fingerprints) values(true,audit.derived_shse_schema_fingerprints());
revoke insert,update,delete,truncate on audit.derived_shse_schema_guard from public;
"""


def _transaction(cursor: Any) -> None:
    connection = getattr(cursor, "connection", None)
    if connection is None or connection.autocommit is not False or connection.info.transaction_status != TransactionStatus.INTRANS:
        raise StockReferenceMigrationError("derived expansion requires host-owned active transaction")


def assert_derived_shse_stock_reference_authority_schema(cursor: Any) -> None:
    """Fail closed after unsupported old-v2 narrowing, including empty installations."""
    _transaction(cursor)
    cursor.execute("select audit.assert_derived_shse_schema()")


def apply_derived_shse_stock_reference_authority_migration(cursor: Any) -> None:
    """Expand installed v2 once; the caller owns lock, commit and rollback."""
    _transaction(cursor)
    cursor.execute("select to_regclass('audit.derived_shse_schema_guard') as marker")
    if cursor.fetchone()["marker"] is not None:
        assert_derived_shse_stock_reference_authority_schema(cursor)
        return
    cursor.execute("""select to_regprocedure('audit.validate_exchange_authority_record()') as audit_guard,
      to_regprocedure('ref.validate_stock_authority_parent()') as ref_guard,
      to_regclass('audit.stock_authority_input_item') as items""")
    row = cursor.fetchone()
    if row is None or any(v is None for v in row.values()):
        raise StockReferenceMigrationError("installed v2 authority schema required; never rerun v2 expansion automatically")
    cursor.execute("select pg_advisory_xact_lock(hashtext('markethub:stock-fact-publication'))")
    for statement in DERIVED_SHSE_STOCK_REFERENCE_AUTHORITY_SCHEMA_SQL:
        cursor.execute(statement)
    assert_derived_shse_stock_reference_authority_schema(cursor)

_SCOPE = '\'{"exchanges":["SHSE"],"security_type":"A_SHARE","lifecycle":["L","P","D"]}\'::jsonb'

_LEGACY_V2_AUDIT_WITH_DERIVED_DISPATCH = r"""
    create or replace function audit.validate_exchange_authority_record()
    returns trigger language plpgsql as $$
    declare parent audit.stock_authority_input%rowtype; native jsonb; mask jsonb;
    begin
      if tg_table_name = 'stock_authority_input' then
        if new.provider = 'derived_stock_reference' then
          perform audit.validate_derived_shse_input(to_jsonb(new));
          return new;
        end if;
      else
        select * into parent from audit.stock_authority_input where input_id=new.input_id;
        if parent.provider = 'derived_stock_reference' then
          perform audit.validate_derived_shse_child(tg_table_name,to_jsonb(new),to_jsonb(parent));
          return new;
        end if;
      end if;
      if tg_table_name = 'stock_authority_input' then
        if new.format_version is not null then
          if not coalesce((
            new.provider = 'exchange_official'
            and new.format_version = 'markethub-stock-authority-bundle-v2'
            and new.contract_version = 'exchange-official-lifecycle-v1'
            and audit.valid_exchange_authority_scope(new.scope)
            and new.details->>'format_version' = new.format_version
            and new.details->>'provider' = new.provider
            and new.details->'scope' = new.scope
            and new.details->>'contract_version' = new.contract_version
            and new.details->>'input_id' = new.input_id
            and new.details->>'content_sha256' = new.content_sha256
            and new.details->>'fresh_through' = new.fresh_through::text
            and (new.details->'capture'->>'capture_completed_at_utc')::timestamptz = new.source_refreshed_at
            and new.details->'capture'->'scope' = new.scope
            and new.details->'capture'->>'provider' = new.provider
            and new.details->'capture'->>'contract_version' = new.contract_version
            and new.details->'capture'->>'format_version' = 'exchange-official-stock-authority-capture-v1'
            and new.details->'capture'->>'capture_sha256' ~ '^[0-9a-f]{64}$'
            and new.details->>'bundle_sha256' ~ '^[0-9a-f]{64}$'
            and jsonb_array_length(new.details->'capture'->'items') = new.candidate_count
            and jsonb_array_length(new.details->'capture'->'partitions') > 0
            and new.candidate_count > 0 and new.request_status = 'accepted'
          ), false) then
            raise exception 'incomplete v2 authority input contract';
          end if;
        end if;
        return new;
      end if;
      select * into parent from audit.stock_authority_input where input_id = new.input_id;
      if not found then raise exception 'authority parent does not exist'; end if;
      if tg_table_name = 'stock_authority_input_item' then
        if parent.format_version is null then
          if new.owned_fields is not null or new.details is not null then
            raise exception 'v1 item cannot carry v2 ownership';
          end if;
          return new;
        end if;
        mask := new.owned_fields;
        if not coalesce((
          parent.request_status = 'accepted'
          and parent.scope->'exchanges' ? new.market
          and jsonb_typeof(mask) = 'array'
          and mask in (
            '["code","delisted_date","list_status","listed_date","market","name"]'::jsonb,
            '["code","delisted_date","list_status","listed_date","listing_board","market","name"]'::jsonb)
          and new.industry = '' and new.area = ''
          and new.listed_date is not null
          and ((new.list_status = 'D' and new.delisted_date >= new.listed_date)
               or (new.list_status in ('L','P') and new.delisted_date is null))
          and ((mask ? 'listing_board' and new.listing_board <> '')
               or (not (mask ? 'listing_board') and new.listing_board = ''))
          and new.details->'owned_fields' = mask
          and new.details->>'market' = new.market and new.details->>'code' = new.code
          and new.details->>'name' = new.name and new.details->>'list_status' = new.list_status
          and new.details->>'industry' = new.industry and new.details->>'area' = new.area
          and new.details->>'listing_board' = new.listing_board
          and new.details->>'listed_date' = new.listed_date::text
          and new.details->>'delisted_date' = coalesce(new.delisted_date::text, '')
          and jsonb_array_length(new.details->'evidence_refs') > 0
          and exists (select 1 from jsonb_array_elements(parent.details->'capture'->'items') item
                      where item = new.details)
        ), false) then raise exception 'incomplete v2 authority item/ownership contract'; end if;
      elsif tg_table_name = 'stock_reference_reconciliation' then
        if parent.format_version is null then
          if new.provider <> 'tushare' or new.format_version is not null or new.scope is not null
             or new.contract_version is not null or new.details is not null then
            raise exception 'invalid v1 reconciliation contract';
          end if;
        elsif not coalesce((
          parent.request_status = 'accepted' and new.provider = parent.provider
          and new.format_version = parent.format_version and new.scope = parent.scope
          and new.contract_version = parent.contract_version and new.input_sha256 = parent.content_sha256
          and new.fresh_through = parent.fresh_through
          and new.details->>'format_version' = 'scoped-stock-reconciliation-v2'
          and new.details->'scope' = new.scope
          and new.details->>'input_id' = new.input_id
          and new.details->>'normalized_output_sha256' = new.normalized_output_sha256
          and jsonb_typeof(new.details->'field_actions') = 'array'
          and jsonb_typeof(new.details->'effective_output') = 'array'
          and new.missing_count = 0 and new.conflict_count = 0
        ), false) then raise exception 'incomplete v2 reconciliation contract'; end if;
      end if;
      return new;
    end $$
    """
_LEGACY_V2_REFERENCE_WITH_DERIVED_DISPATCH = r"""
    create or replace function ref.validate_stock_authority_parent()
    returns trigger language plpgsql as $$
    declare parent audit.stock_authority_input%rowtype;
    begin
      if new.identity_status='authoritative' and new.authority_provider='derived_stock_reference' then
        select * into parent from audit.stock_authority_input where input_id=new.authority_input_id;
        if not coalesce(parent.provider='derived_stock_reference'
          and parent.format_version='markethub-stock-authority-bundle-derived-shse-v1'
          and parent.contract_version='derived-shse-accepted-history-v1'
          and parent.request_status='accepted' and new.market='SHSE'
          and new.identity_source='derived_stock_reference_catalog'
          and new.authority_verified_at=parent.source_refreshed_at
          and exists(select 1 from audit.stock_authority_input_item i
            where i.input_id=parent.input_id and i.market=new.market and i.code=new.code
            and i.name=new.name and i.listed_date is not distinct from new.listed_date
            and i.delisted_date is not distinct from new.delisted_date
            and i.listing_board=new.listing_board and i.listing_board=new.board_type),false)
        then raise exception 'invalid derived SHSE identity parent/clock/value'; end if;
        return new;
      end if;
      if new.identity_status = 'authoritative' then
        select * into parent from audit.stock_authority_input where input_id = new.authority_input_id;
        if not found or parent.request_status <> 'accepted' or parent.provider is distinct from new.authority_provider then
          raise exception 'authoritative identity requires matching accepted parent';
        end if;
        if parent.format_version is null then
          if new.identity_source <> 'tushare_catalog' then raise exception 'invalid v1 identity source'; end if;
        elsif not coalesce((
          parent.format_version = 'markethub-stock-authority-bundle-v2'
          and parent.provider = 'exchange_official' and new.identity_source = 'exchange_official_catalog'
          and parent.scope->'exchanges' ? new.market
          and exists (select 1 from audit.stock_authority_input_item item
                      where item.input_id = parent.input_id and item.market = new.market and item.code = new.code
                        and item.name = new.name and item.listed_date is not distinct from new.listed_date
                        and item.delisted_date is not distinct from new.delisted_date)
        ), false) then raise exception 'invalid scoped v2 identity parent'; end if;
      end if;
      return new;
    end $$
    """

DERIVED_SCHEMA_VERSION = "derived-shse-shared-schema-v1"
DERIVED_SHSE_STOCK_REFERENCE_AUTHORITY_SCHEMA_SQL = (
    _DERIVED_HELPERS,
    'alter table audit.stock_authority_input drop constraint if exists stock_authority_input_provider_check',
    '\n    alter table audit.stock_authority_input add constraint stock_authority_input_provider_check check (\n      (provider = \'tushare\' and format_version is null and scope is null\n       and contract_version is null and details is null)\n      or\n      (provider = \'exchange_official\' and format_version is not null\n       and format_version = \'markethub-stock-authority-bundle-v2\'\n       and audit.valid_exchange_authority_scope(scope)\n       and contract_version is not null and contract_version = \'exchange-official-lifecycle-v1\'\n       and details is not null and jsonb_typeof(details) = \'object\'\n       and details->>\'format_version\' = format_version\n       and details->>\'provider\' = provider and details->\'scope\' = scope\n       and details->>\'contract_version\' = contract_version\n       and details->>\'input_id\' = input_id and details->>\'content_sha256\' = content_sha256\n       and details->>\'fresh_through\' = fresh_through::text\n       and details->\'capture\'->>\'capture_completed_at_utc\' is not null\n       and details->\'capture\'->\'scope\' = scope\n       and details->\'capture\'->>\'provider\' = provider\n       and details->\'capture\'->>\'contract_version\' = contract_version\n       and details->\'capture\'->>\'format_version\' = \'exchange-official-stock-authority-capture-v1\'\n       and details->\'capture\'->>\'capture_sha256\' ~ \'^[0-9a-f]{64}$\'\n       and details->>\'bundle_sha256\' ~ \'^[0-9a-f]{64}$\'\n       and jsonb_typeof(details->\'capture\'->\'partitions\') = \'array\'\n       and jsonb_array_length(details->\'capture\'->\'partitions\') > 0\n       and jsonb_typeof(details->\'capture\'->\'items\') = \'array\'\n       and jsonb_array_length(details->\'capture\'->\'items\') = candidate_count\n       and request_status = \'accepted\' and candidate_count > 0\n       and fresh_through is not null)\n\n      or coalesce((provider=\'derived_stock_reference\'\n        and format_version=\'markethub-stock-authority-bundle-derived-shse-v1\'\n        and contract_version=\'derived-shse-accepted-history-v1\'\n        and scope=\'{"exchanges":["SHSE"],"security_type":"A_SHARE","lifecycle":["L","P","D"]}\'::jsonb\n        and jsonb_typeof(details)=\'object\'),false)\n    )\n',
    'alter table audit.stock_reference_reconciliation drop constraint if exists stock_reference_reconciliation_provider_check',
    '\n    alter table audit.stock_reference_reconciliation add constraint stock_reference_reconciliation_provider_check check (\n      (provider = \'tushare\' and format_version is null and scope is null and contract_version is null and details is null)\n      or (provider = \'exchange_official\' and format_version is not null\n          and format_version = \'markethub-stock-authority-bundle-v2\'\n          and audit.valid_exchange_authority_scope(scope)\n          and contract_version is not null and contract_version = \'exchange-official-lifecycle-v1\'\n          and details is not null)\n\n      or coalesce((provider=\'derived_stock_reference\'\n        and format_version=\'markethub-stock-authority-bundle-derived-shse-v1\'\n        and contract_version=\'derived-shse-accepted-history-v1\'\n        and scope=\'{"exchanges":["SHSE"],"security_type":"A_SHARE","lifecycle":["L","P","D"]}\'::jsonb\n        and jsonb_typeof(details)=\'object\'),false)\n    )\n',
    'alter table ref.stock drop constraint if exists stock_identity_source_check',
    "alter table ref.stock add constraint stock_identity_source_check check(identity_source in('legacy','stock_daily_1d','catalog_partial','tushare_catalog','exchange_official_catalog','derived_stock_reference_catalog'))",
    'alter table ref.stock drop constraint if exists stock_identity_status_check',
    "\n    alter table ref.stock add constraint stock_identity_status_check check (\n      (identity_status = 'provisional' and authority_provider is null\n       and authority_input_id is null and authority_verified_at is null)\n      or (identity_status = 'authoritative' and (\n            (identity_source = 'tushare_catalog' and authority_provider = 'tushare')\n            or (identity_source = 'exchange_official_catalog' and authority_provider = 'exchange_official')\n            or (identity_source = 'derived_stock_reference_catalog' and authority_provider = 'derived_stock_reference'))\n          and authority_provider is not null and authority_input_id is not null\n          and authority_input_id ~ '^[0-9a-f]{64}$' and authority_verified_at is not null and btrim(name) <> '')\n    )\n    ",
    _LEGACY_V2_AUDIT_WITH_DERIVED_DISPATCH,
    _LEGACY_V2_REFERENCE_WITH_DERIVED_DISPATCH,
    _BINDING_SQL,
    _FINGERPRINT_SQL,
)
