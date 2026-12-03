{#
  Власний generic-тест: значення в колонці не може бути від'ємним.
  Тест повертає рядки, що порушують правило; 0 рядків — тест пройдено.
#}
{% test non_negative(model, column_name) %}
select *
from {{ model }}
where {{ column_name }} < 0
{% endtest %}
