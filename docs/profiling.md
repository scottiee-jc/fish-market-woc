# Profiling notes

## Potential issues 

1. 55.03 of rows have null values under delivery addresses and postcode - potentially fine as it might be walk ins, but would need validating
2. Unit prices are not uniform - some are doubles, some are ints, some include £ signs
3. Some values are capitalised, some aren't - should ideally be standardised (all caps, all lowercase or all initials capitalised)
4. Dates are not standardised
5. Some values contain multiple whitespaces (e.g. preceding names)
6. Order-ID min value if 000001 and max is 009631 - but there are 17005 rows, which indicates a lot of rows contain the same order id
7. some telephone numbers contain whitespaces whilst others don't
8. post codes are not standardised - some lowercase and some are upper case

## Table

- Row counts: 17005
- Every column a VARCHAR type

- Email null percent - 2.98
- Phone null percent - 2.02
- Delivery and postcode null percent - 55.03 (indicates walk ins?)
- discount null percent - 93.45
- notes null percent - 82.42


### "Fish" data when queried

| FISH | QUANTITY |

│ Mackerel  │         2479 │

│ Salmon    │         2430 │

│ Cod       │         2291 │

│ Sea Bass  │         1764 │

│ Trout     │         1632 │

│ Haddock   │         1430 │

│ Tuna      │         1392 │

│ Sardines  │         1246 │

│ Carp      │          897 │

│ Marlin    │          435 │

│ cod       │           69 │

│ MACKEREL  │           55 │

│  Mackerel │           52 │

│ Samon     │           45 │

│ salmon    │           44 │

│  Cod      │           44 │

│  Salmon   │           39 │

│ SALMON    │           34 │

│ Seabass   │           32 │

│ Makerel   │           32 │

│ trout     │           25 │

│ SEA BASS  │           25 │

│ TROUT     │           24 │

│  Sea Bass │           24 │

│ SARDINES  │           24 │

│ Trout     │           23 │

│ sardines  │           21 │

│ Sardine   │           20 │

│ haddock   │           20 │

│ HADDOCK   │           19 │

│ Hadock    │           19 │

│  Haddock  │           18 │

│ marlin    │           17 │

│  Tuna     │           17 │

│ TUNA      │           16 │

│  Sardines │           15 │

│  Carp     │           14 │

│ CARP      │           10 │

│ MARLIN    │            9 │

│  Marlin   │            5 │


# key issues:

1. mispelling of fish names causing them to be identified as seperate product
2. fish products identified as seperate products based on case sensitivity 