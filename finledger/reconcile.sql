WITH selected AS (
    SELECT kind, payment_ref, currency, amount_minor
    FROM finledger.movements
    WHERE (%(as_of)s::timestamptz IS NULL OR occurred_at <= %(as_of)s::timestamptz)
      AND (%(recorded_through)s::timestamptz IS NULL
           OR recorded_at <= %(recorded_through)s::timestamptz)
),
bookings AS (
    SELECT payment_ref, currency, amount_minor
    FROM selected
    WHERE kind = 'booking'
),
settlement_currency AS (
    SELECT payment_ref, currency, sum(amount_minor) AS total_minor
    FROM selected
    WHERE kind = 'settlement'
    GROUP BY payment_ref, currency
),
settlements AS (
    SELECT payment_ref, jsonb_object_agg(currency, total_minor) AS totals
    FROM settlement_currency
    GROUP BY payment_ref
),
reconciled AS (
    SELECT coalesce(b.payment_ref, s.payment_ref) AS payment_ref,
           b.currency AS expected_currency,
           b.amount_minor AS expected_minor,
           coalesce(s.totals, '{}'::jsonb) AS settlement_totals,
           CASE WHEN b.currency IS NOT NULL
                THEN coalesce((s.totals ->> b.currency)::numeric, 0)
           END AS settled_in_expected_minor,
           CASE
               WHEN b.payment_ref IS NULL THEN 'unmatched_settlement'
               WHEN s.payment_ref IS NULL THEN 'pending'
               WHEN s.totals - b.currency <> '{}'::jsonb THEN 'currency_mismatch'
               WHEN (s.totals ->> b.currency)::numeric < b.amount_minor THEN 'underpaid'
               WHEN (s.totals ->> b.currency)::numeric > b.amount_minor THEN 'overpaid'
               ELSE 'matched'
           END AS status
    FROM bookings AS b
    FULL OUTER JOIN settlements AS s USING (payment_ref)
)
SELECT *,
       CASE WHEN status NOT IN ('currency_mismatch', 'unmatched_settlement')
            THEN settled_in_expected_minor - expected_minor
       END AS variance_minor
FROM reconciled
ORDER BY payment_ref COLLATE "C";
