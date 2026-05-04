package com.javarush;

import com.javarush.dao.CityDAO;
import com.javarush.dao.CountryDAO;
import com.javarush.domain.City;
import com.javarush.domain.Country;
import com.javarush.domain.CountryLanguage;
import com.javarush.redis.CityCountry;
import com.javarush.redis.Language;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisStringCommands;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.cfg.Configuration;
import org.hibernate.cfg.Environment;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;

public class Main {
    private final SessionFactory sessionFactory;
    private final RedisClient redisClient;
    private final ObjectMapper mapper;
    private final CityDAO cityDAO;
    private final CountryDAO countryDAO;

    public Main() {
        sessionFactory = prepareRelationalDb();
        cityDAO = new CityDAO(sessionFactory);
        countryDAO = new CountryDAO(sessionFactory);
        redisClient = prepareRedisClient();
        mapper = new ObjectMapper();
    }

    private SessionFactory prepareRelationalDb() {
        Properties properties = new Properties();
        properties.put(Environment.DIALECT, "org.hibernate.dialect.MySQL8Dialect");
        properties.put(Environment.DRIVER, "com.mysql.cj.jdbc.Driver");
        properties.put(Environment.URL, "jdbc:mysql://localhost:3307/world?useSSL=false&serverTimezone=UTC&allowPublicKeyRetrieval=true");
        properties.put(Environment.USER, "root");
        properties.put(Environment.PASS, "PassWD2026");
        properties.put(Environment.CURRENT_SESSION_CONTEXT_CLASS, "thread");
        properties.put(Environment.HBM2DDL_AUTO, "validate");
        properties.put(Environment.SHOW_SQL, "true");
        properties.put(Environment.FORMAT_SQL, "true");
        properties.put(Environment.STATEMENT_BATCH_SIZE, "100");

        return new Configuration()
                .addAnnotatedClass(City.class)
                .addAnnotatedClass(Country.class)
                .addAnnotatedClass(CountryLanguage.class)
                .addProperties(properties)
                .buildSessionFactory();
    }

    // Настройка Redis
    private RedisClient prepareRedisClient() {
        try {
            RedisClient redisClient = RedisClient.create(RedisURI.create("localhost", 6379));
            try (StatefulRedisConnection<String, String> connection = redisClient.connect()) {
                System.out.println("✅ Connected to Redis");
            }
            return redisClient;
        } catch (Exception e) {
            System.out.println("⚠️ Redis не доступен, продолжаем без него");
            return null;
        }
    }

    // Метод получения всех данных из MySQL
    private List<City> fetchDataFromMysql() {
        try (Session session = sessionFactory.getCurrentSession()) {
            List<City> allCities = new ArrayList<>();
            session.beginTransaction();

            // Загружаем все страны с языками (оптимизация)
            List<Country> countries = countryDAO.getAll();
            System.out.println("📊 Загружено стран: " + countries.size());

            // Получаем города пачками по 500 штук
            int totalCount = cityDAO.getTotalCount();
            int step = 500;
            System.out.println("📊 Всего городов: " + totalCount);

            for (int i = 0; i < totalCount; i += step) {
                List<City> cities = cityDAO.getItems(i, step);
                allCities.addAll(cities);
                System.out.println("✅ Загружено городов: " + allCities.size() + " / " + totalCount);
            }

            session.getTransaction().commit();
            System.out.println("🎉 Все данные загружены! Городов: " + allCities.size());
            return allCities;
        } catch (Exception e) {
            System.err.println("❌ Ошибка при загрузке данных: " + e.getMessage());
            e.printStackTrace();
            return new ArrayList<>();
        }
    }

    // Метод трансформации данных для Redis
    private List<CityCountry> transformData(List<City> cities) {
        System.out.println("🔄 Начинаем трансформацию данных для Redis...");

        List<CityCountry> transformedData = cities.stream().map(city -> {
            CityCountry cityCountry = new CityCountry();

            try {
                cityCountry.setId(city.getId());
                cityCountry.setName(city.getName());
                cityCountry.setPopulation(city.getPopulation());
                cityCountry.setDistrict(city.getDistrict());

                Country country = city.getCountry();
                if (country != null) {
                    cityCountry.setAlternativeCountryCode(country.getAlternativeCode());
                    cityCountry.setContinent(country.getContinent());
                    cityCountry.setCountryCode(country.getCode());
                    cityCountry.setCountryName(country.getName());
                    cityCountry.setCountryPopulation(country.getPopulation());
                    cityCountry.setCountryRegion(country.getRegion());
                    cityCountry.setCountrySurfaceArea(country.getSurfaceArea());

                    Set<CountryLanguage> countryLanguages = country.getLanguages();
                    if (countryLanguages != null) {
                        Set<Language> languages = countryLanguages.stream().map(cl -> {
                            Language language = new Language();
                            language.setLanguage(cl.getLanguage());
                            language.setIsOfficial(cl.getIsOfficial());
                            language.setPercentage(cl.getPercentage());
                            return language;
                        }).collect(Collectors.toSet());
                        cityCountry.setLanguages(languages);
                    }
                }
            } catch (Exception e) {
                System.err.println("Ошибка при трансформации города ID=" + city.getId() + ": " + e.getMessage());
            }

            return cityCountry;
        }).collect(Collectors.toList());

        System.out.println("✨ Трансформация завершена! Подготовлено объектов: " + transformedData.size());
        return transformedData;
    }

    // Запись данных в Redis
    private void pushToRedis(List<CityCountry> data) {
        if (redisClient == null) {
            System.out.println("⚠️ Redis не доступен, запись данных пропущена");
            return;
        }

        try (StatefulRedisConnection<String, String> connection = redisClient.connect()) {
            RedisStringCommands<String, String> sync = connection.sync();
            for (CityCountry cityCountry : data) {
                try {
                    sync.set(String.valueOf(cityCountry.getId()), mapper.writeValueAsString(cityCountry));
                } catch (Exception e) {
                    e.printStackTrace();
                }
            }
            System.out.println("✅ Данные записаны в Redis. Количество записей: " + data.size());
        }
    }

    // Тестирование скорости чтения из Redis
    private void testRedisData(List<Integer> ids) {
        if (redisClient == null) {
            System.out.println("⚠️ Redis не доступен");
            return;
        }

        try (StatefulRedisConnection<String, String> connection = redisClient.connect()) {
            RedisStringCommands<String, String> sync = connection.sync();
            for (Integer id : ids) {
                String value = sync.get(String.valueOf(id));
                try {
                    mapper.readValue(value, CityCountry.class);
                } catch (Exception e) {
                    e.printStackTrace();
                }
            }
        }
    }

    // Тестирование скорости чтения из MySQL
    private void testMysqlData(List<Integer> ids) {
        try (Session session = sessionFactory.getCurrentSession()) {
            session.beginTransaction();
            for (Integer id : ids) {
                City city = cityDAO.getById(id);
                Set<CountryLanguage> languages = city.getCountry().getLanguages();
            }
            session.getTransaction().commit();
        }
    }

    // Закрытие ресурсов
    private void shutdown() {
        if (sessionFactory != null) {
            sessionFactory.close();
        }
        if (redisClient != null) {
            redisClient.shutdown();
        }
    }

    public static void main(String[] args) {
        System.out.println("🚀 Запуск проекта...\n");

        Main main = new Main();

        // Шаг 1: Получаем все данные из MySQL
        List<City> allCities = main.fetchDataFromMysql();

        if (allCities.isEmpty()) {
            System.err.println("❌ Не удалось загрузить данные из MySQL. Проверьте подключение к БД.");
            main.shutdown();
            return;
        }

        // Шаг 2: Трансформируем данные для Redis
        List<CityCountry> preparedData = main.transformData(allCities);

        // Шаг 3: Записываем данные в Redis
        main.pushToRedis(preparedData);

        // Закрываем текущую сессию Hibernate для чистоты теста
        main.sessionFactory.getCurrentSession().close();

        // Выбираем 10 ID городов для теста
        List<Integer> ids = List.of(3, 2545, 123, 4, 189, 89, 3458, 1189, 10, 102);

        // Шаг 4: Тестируем скорость Redis
        long redisTime = 0;
        if (main.redisClient != null) {
            long startRedis = System.currentTimeMillis();
            main.testRedisData(ids);
            long stopRedis = System.currentTimeMillis();
            redisTime = stopRedis - startRedis;
        }

        // Шаг 5: Тестируем скорость MySQL
        long startMysql = System.currentTimeMillis();
        main.testMysqlData(ids);
        long stopMysql = System.currentTimeMillis();
        long mysqlTime = stopMysql - startMysql;

        // Вывод сравнения на разных строках
        System.out.println("\n📊 Сравнение скорости получения 10 записей:");
        System.out.println("Redis: " + redisTime + " ms");
        System.out.println("MySQL: " + mysqlTime + " ms");

        // Показываем пример данных
        if (!preparedData.isEmpty()) {
            CityCountry example = preparedData.get(0);
            System.out.println("\n📝 Пример трансформированных данных:");
            System.out.println("  Город: " + example.getName());
            System.out.println("  Страна: " + example.getCountryName());
            System.out.println("  Население города: " + example.getPopulation());
            System.out.println("  Население страны: " + example.getCountryPopulation());
            System.out.println("  Континент: " + example.getContinent());
            System.out.println("  Количество языков: " + (example.getLanguages() != null ? example.getLanguages().size() : 0));
        }

        main.shutdown();
        System.out.println("\n✅ Проект успешно выполнен!");
    }
}
//