/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.spark.validation;

import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Consumer;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.NamespaceNotEmptyException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NoSuchViewException;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.rest.BaseHTTPClient;
import org.apache.iceberg.rest.CatalogHandlers;
import org.apache.iceberg.rest.Endpoint;
import org.apache.iceberg.rest.HTTPRequest;
import org.apache.iceberg.rest.HTTPRequest.HTTPMethod;
import org.apache.iceberg.rest.ImmutableHTTPRequest;
import org.apache.iceberg.rest.ParserContext;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.rest.RESTCatalogProperties.SnapshotMode;
import org.apache.iceberg.rest.RESTClient;
import org.apache.iceberg.rest.RESTResponse;
import org.apache.iceberg.rest.RESTUtil;
import org.apache.iceberg.rest.auth.AuthSession;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.CreateViewRequest;
import org.apache.iceberg.rest.requests.FetchScanTasksRequest;
import org.apache.iceberg.rest.requests.PlanTableScanRequest;
import org.apache.iceberg.rest.requests.RegisterTableRequest;
import org.apache.iceberg.rest.requests.RenameTableRequest;
import org.apache.iceberg.rest.requests.UpdateNamespacePropertiesRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.ConfigResponse;
import org.apache.iceberg.rest.responses.ErrorResponse;

/**
 * A REST catalog whose client answers requests in this JVM instead of sending them to a server.
 *
 * <p>Catalogs with the same URI share their tables. The requests are recorded, so a case can
 * compare what each Spark version asks the server for.
 */
public class MockRestCatalog extends RESTCatalog {
  private static final Map<String, InMemoryCatalog> BACKENDS = Maps.newConcurrentMap();
  private static final List<String> REQUESTS = Lists.newArrayList();
  private static final Map<Class<? extends Exception>, Integer> ERROR_CODES =
      ImmutableMap.of(
          NoSuchNamespaceException.class, 404,
          NoSuchTableException.class, 404,
          NoSuchViewException.class, 404,
          AlreadyExistsException.class, 409,
          CommitFailedException.class, 409,
          NamespaceNotEmptyException.class, 409,
          IllegalArgumentException.class, 400);
  private static final List<Endpoint> ENDPOINTS =
      Lists.transform(
          List.of(
              "GET /v1/{prefix}/namespaces",
              "POST /v1/{prefix}/namespaces",
              "HEAD /v1/{prefix}/namespaces/{namespace}",
              "GET /v1/{prefix}/namespaces/{namespace}",
              "DELETE /v1/{prefix}/namespaces/{namespace}",
              "POST /v1/{prefix}/namespaces/{namespace}/properties",
              "GET /v1/{prefix}/namespaces/{namespace}/tables",
              "POST /v1/{prefix}/namespaces/{namespace}/tables",
              "HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}",
              "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
              "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}",
              "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}",
              "POST /v1/{prefix}/namespaces/{namespace}/register",
              "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/metrics",
              "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan",
              "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}",
              "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}",
              "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/tasks",
              "POST /v1/{prefix}/tables/rename",
              "GET /v1/{prefix}/namespaces/{namespace}/views",
              "POST /v1/{prefix}/namespaces/{namespace}/views",
              "HEAD /v1/{prefix}/namespaces/{namespace}/views/{view}",
              "GET /v1/{prefix}/namespaces/{namespace}/views/{view}",
              "POST /v1/{prefix}/namespaces/{namespace}/views/{view}",
              "DELETE /v1/{prefix}/namespaces/{namespace}/views/{view}",
              "POST /v1/{prefix}/views/rename"),
          Endpoint::fromString);

  public MockRestCatalog() {
    super(properties -> new MockClient(properties.get(CatalogProperties.URI)));
  }

  /** Returns the requests since the last call, with how often each of them was sent. */
  static List<String> takeRequests() {
    Map<String, Integer> counts = Maps.newTreeMap();
    synchronized (REQUESTS) {
      REQUESTS.forEach(request -> counts.merge(request, 1, Integer::sum));
      REQUESTS.clear();
    }

    return counts.entrySet().stream()
        .map(request -> request.getKey() + " x" + request.getValue())
        .toList();
  }

  private static class MockClient extends BaseHTTPClient {
    private static final String SEPARATOR = "%1F";
    private final InMemoryCatalog backend;

    private MockClient(String uri) {
      this.backend =
          BACKENDS.computeIfAbsent(
              uri,
              key -> {
                InMemoryCatalog catalog = new InMemoryCatalog();
                catalog.initialize(
                    "backend", Map.of(CatalogProperties.WAREHOUSE_LOCATION, key + "/warehouse"));
                return catalog;
              });
    }

    @Override
    public RESTClient withAuthSession(AuthSession session) {
      return this;
    }

    @Override
    protected HTTPRequest buildRequest(
        HTTPMethod method,
        String path,
        Map<String, String> queryParams,
        Map<String, String> headers,
        Object body) {
      return ImmutableHTTPRequest.builder()
          .baseUri(URI.create("http://localhost"))
          .method(method)
          .path(path)
          .queryParameters(queryParams != null ? queryParams : Map.of())
          .body(body)
          .build();
    }

    @Override
    protected <T extends RESTResponse> T execute(
        HTTPRequest request,
        Class<T> responseType,
        Consumer<ErrorResponse> errorHandler,
        Consumer<Map<String, String>> responseHeaders) {
      record(request);
      try {
        RESTResponse response = handle(request);
        return responseType != null ? responseType.cast(response) : null;
      } catch (RuntimeException e) {
        errorHandler.accept(
            ErrorResponse.builder()
                .responseCode(ERROR_CODES.getOrDefault(e.getClass(), 500))
                .withType(e.getClass().getSimpleName())
                .withMessage(e.getMessage())
                .build());
        throw e;
      }
    }

    @Override
    protected <T extends RESTResponse> T execute(
        HTTPRequest request,
        Class<T> responseType,
        Consumer<ErrorResponse> errorHandler,
        Consumer<Map<String, String>> responseHeaders,
        ParserContext parserContext) {
      // responses are not serialized, so there is nothing to parse
      return execute(request, responseType, errorHandler, responseHeaders);
    }

    private static void record(HTTPRequest request) {
      if (request.path().endsWith("/metrics")) {
        // reports are sent in the background, so their order differs between runs
        return;
      }

      String path =
          request.path().replaceFirst("^/?v1/", "/").replaceFirst("/plan/.*", "/plan/{plan-id}");
      String parameters = new TreeMap<>(request.queryParameters()).toString();
      synchronized (REQUESTS) {
        REQUESTS.add(request.method() + " " + path + (parameters.equals("{}") ? "" : parameters));
      }
    }

    private RESTResponse handle(HTTPRequest request) {
      String[] path = request.path().replaceFirst("^/?v1/", "").split("/");
      switch (path[0]) {
        case "config":
          return ConfigResponse.builder()
              .withEndpoints(ENDPOINTS)
              .withDefault(CatalogProperties.FILE_IO_IMPL, InMemoryFileIO.class.getName())
              .build();
        case "tables":
          CatalogHandlers.renameTable(backend, (RenameTableRequest) request.body());
          return null;
        case "views":
          CatalogHandlers.renameView(backend, (RenameTableRequest) request.body());
          return null;
        case "namespaces":
          return path.length < 3 || path[2].equals("properties")
              ? handleNamespace(request, path)
              : handleNamespaceContent(request, path);
        default:
          throw new UnsupportedOperationException("No route for " + request.path());
      }
    }

    private RESTResponse handleNamespace(HTTPRequest request, String[] path) {
      if (path.length == 1) {
        String parent = request.queryParameters().get("parent");
        return request.method() == HTTPMethod.POST
            ? CatalogHandlers.createNamespace(backend, (CreateNamespaceRequest) request.body())
            : CatalogHandlers.listNamespaces(
                backend, parent != null ? Namespace.of(parent.split("\u001f")) : Namespace.empty());
      }

      Namespace namespace = RESTUtil.decodeNamespace(path[1], SEPARATOR);
      if (path.length == 3) {
        return CatalogHandlers.updateNamespaceProperties(
            backend, namespace, (UpdateNamespacePropertiesRequest) request.body());
      }

      switch (request.method()) {
        case HEAD:
          CatalogHandlers.loadNamespace(backend, namespace);
          return null;
        case DELETE:
          CatalogHandlers.dropNamespace(backend, namespace);
          return null;
        default:
          return CatalogHandlers.loadNamespace(backend, namespace);
      }
    }

    private RESTResponse handleNamespaceContent(HTTPRequest request, String[] path) {
      Namespace namespace = RESTUtil.decodeNamespace(path[1], SEPARATOR);
      boolean isPost = request.method() == HTTPMethod.POST;
      if (path[2].equals("register")) {
        return CatalogHandlers.registerTable(
            backend, namespace, (RegisterTableRequest) request.body());
      } else if (path.length == 3 && path[2].equals("tables")) {
        return isPost
            ? createTable(namespace, (CreateTableRequest) request.body())
            : CatalogHandlers.listTables(backend, namespace);
      } else if (path.length == 3) {
        return isPost
            ? CatalogHandlers.createView(backend, namespace, (CreateViewRequest) request.body())
            : CatalogHandlers.listViews(backend, namespace);
      }

      TableIdentifier identifier = TableIdentifier.of(namespace, RESTUtil.decodeString(path[3]));
      if (path[2].equals("views")) {
        return handleView(request, identifier);
      }

      return path.length == 4
          ? handleTable(request, identifier)
          : handleTableAction(request, identifier, path);
    }

    private RESTResponse createTable(Namespace namespace, CreateTableRequest request) {
      return request.stageCreate()
          ? CatalogHandlers.stageTableCreate(backend, namespace, request)
          : CatalogHandlers.createTable(backend, namespace, request);
    }

    private RESTResponse handleTable(HTTPRequest request, TableIdentifier identifier) {
      switch (request.method()) {
        case HEAD:
          CatalogHandlers.loadTable(backend, identifier, SnapshotMode.ALL);
          return null;
        case POST:
          return CatalogHandlers.updateTable(
              backend, identifier, (UpdateTableRequest) request.body());
        case DELETE:
          if (Boolean.parseBoolean(request.queryParameters().get("purgeRequested"))) {
            CatalogHandlers.purgeTable(backend, identifier);
          } else {
            CatalogHandlers.dropTable(backend, identifier);
          }

          return null;
        default:
          return CatalogHandlers.loadTable(backend, identifier, SnapshotMode.ALL);
      }
    }

    private RESTResponse handleTableAction(
        HTTPRequest request, TableIdentifier identifier, String[] path) {
      switch (path[4]) {
        case "metrics":
          return null;
        case "tasks":
          return CatalogHandlers.fetchScanTasks(
              backend, identifier, (FetchScanTasksRequest) request.body());
        case "plan":
          if (request.method() == HTTPMethod.POST) {
            // one file per task, so that clients have to fetch the tasks
            return CatalogHandlers.planTableScan(
                backend,
                identifier,
                (PlanTableScanRequest) request.body(),
                scan -> false,
                scan -> 1);
          } else if (request.method() == HTTPMethod.DELETE) {
            CatalogHandlers.cancelPlanTableScan(RESTUtil.decodeString(path[5]));
            return null;
          }

          return CatalogHandlers.fetchPlanningResult(
              backend, identifier, RESTUtil.decodeString(path[5]));
        default:
          throw new UnsupportedOperationException("No route for " + request.path());
      }
    }

    private RESTResponse handleView(HTTPRequest request, TableIdentifier identifier) {
      switch (request.method()) {
        case POST:
          return CatalogHandlers.updateView(
              backend, identifier, (UpdateTableRequest) request.body());
        case DELETE:
          CatalogHandlers.dropView(backend, identifier);
          return null;
        case HEAD:
          CatalogHandlers.loadView(backend, identifier);
          return null;
        default:
          return CatalogHandlers.loadView(backend, identifier);
      }
    }

    @Override
    public void close() throws IOException {
      // the backend is shared with other catalogs of the same case
    }
  }
}
