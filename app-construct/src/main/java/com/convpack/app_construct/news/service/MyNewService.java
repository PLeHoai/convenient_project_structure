package com.convpack.app_construct.news.service;

import com.convpack.app_construct.news.repo.model.MyNew;
import com.convpack.app_construct.news.service.dto.NewMyNew;
import com.convpack.app_construct.news.service.dto.NewMyNewInput;
import com.convpack.app_construct.news.service.dto.UpdatedMyNew;

import java.util.List;

public interface MyNewService
{
    NewMyNew newMyNew(NewMyNewInput input);

    UpdatedMyNew updatedMyNew(UpdatedMyNew input);

    MyNew saveMyNew(MyNew myNew);

    List<MyNew> saveMyNews(Iterable<MyNew> myNews);
}
