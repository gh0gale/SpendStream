alter table public.silver_transactions
    add column spending_override numeric,
    add column spending_amount numeric generated always as (coalesce(spending_override, amount)) stored,
    add constraint silver_spending_override_valid check (
        spending_override is null or (
            amount is not null
            and spending_override >= 0
            and spending_override < 'Infinity'::numeric
            and spending_override <= amount
            and spending_override = trunc(spending_override, 2)
        )
    );

create function public.set_payment_spending(p_silver_id uuid, p_amount numeric)
returns void
language plpgsql
security definer
set search_path = ''
as $$
declare
    v_user_id uuid := auth.uid();
begin
    if v_user_id is null then
        raise exception 'Not signed in' using errcode = '28000';
    end if;

    update public.silver_transactions
       set spending_override = nullif(p_amount, amount)
     where id = p_silver_id and user_id = v_user_id;

    if not found then
        raise exception 'Payment not found' using errcode = 'P0002';
    end if;
exception when check_violation then
    raise exception 'Enter an amount from zero to the original payment, with up to two decimal places.'
        using errcode = '22023';
end;
$$;

revoke execute on function public.set_payment_spending(uuid, numeric) from public, anon;
grant execute on function public.set_payment_spending(uuid, numeric) to authenticated;

create or replace view public.gold_monthly_summary
with (security_invoker = true) as
select user_id,
       date_trunc('month', transaction_date)::date as month,
       category,
       round(sum(spending_amount), 2)              as total_amount,
       count(*)::integer                           as txn_count,
       max(created_at)                             as updated_at
  from public.silver_transactions
 where is_categorised
   and category is not null
   and transaction_date is not null
 group by user_id, date_trunc('month', transaction_date)::date, category;
